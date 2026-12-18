<?php declare(strict_types=1);
namespace Nevay\OTelSDK\Otlp\Internal;

use Amp\ByteStream\BufferException;
use Amp\ByteStream\StreamException;
use Amp\Cancellation;
use Amp\CancelledException;
use Amp\CompositeCancellation;
use Amp\DeferredCancellation;
use Amp\Future;
use Amp\Http\Client\HttpClient;
use Amp\Http\Client\HttpException;
use Amp\Http\Client\InvalidRequestException;
use Amp\Http\Client\Request;
use Amp\Http\Client\Response;
use Amp\Http\Client\SocketException;
use Amp\Http\Http2\Http2ConnectionException;
use Composer\InstalledVersions;
use Google\Protobuf\Internal\Message;
use InvalidArgumentException;
use JetBrains\PhpStorm\ExpectedValues;
use Nevay\OTelSDK\Common\Internal\Export\Cancellations;
use Nevay\OTelSDK\Common\Internal\Export\Exporter;
use Nevay\OTelSDK\Otlp\ProtobufFormat;
use Nevay\Sync\Internal\LocalSemaphore;
use Nevay\Sync\Internal\Semaphore;
use OpenTelemetry\API\Metrics\CounterInterface;
use OpenTelemetry\API\Metrics\HistogramInterface;
use OpenTelemetry\API\Metrics\UpDownCounterInterface;
use Psr\Http\Message\UriInterface;
use Psr\Log\LoggerInterface;
use Revolt\EventLoop;
use Throwable;
use function Amp\ByteStream\buffer;
use function Amp\async;
use function Amp\delay;
use function array_key_last;
use function assert;
use function function_exists;
use function hrtime;
use function implode;
use function in_array;
use function max;
use function sprintf;
use function str_split;
use function strlen;
use function strtolower;
use function strtotime;
use function time;
use function trim;
use const PHP_INT_MAX;

/**
 * @internal
 *
 * @template T
 * @template P of Message
 * @template R of Message
 * @implements Exporter<T>
 */
abstract class OtlpHttpExporter implements Exporter {

    /**
     * Headers the exporter takes over from the caller's `headers` option: `content-type` from its
     * `format`, `user-agent` from its own identity, and `content-encoding` from its `compression`.
     * No OTLP text names any header as non-overridable - the `Headers` option is unqualified - so
     * this list is our own policy, justified by the wire format alone: the Content-Type MUST match
     * the encoded payload, so a second value leaves the request without one answer.
     *
     * @var list<string>
     */
    private const OWNED_HEADERS = [
        'content-encoding',
        'content-type',
        'user-agent',
    ];

    /**
     * Neither `\inflate_add()` nor `\zstd_uncompress_add()` can cap what a single call allocates,
     * so each chunk is fed to the decoder in slices of this size and the decoded bound is checked
     * after every slice: the peak stays at the limit plus one slice's worth of expansion.
     */
    private const DECODE_SLICE_SIZE = 8192;

    private readonly HttpClient $client;
    private readonly UriInterface $endpoint;

    private readonly ProtobufFormat $format;

    /**
     * The request compression in force. Not readonly: the 415 downgrade writes it once, and the
     * downgrade persists for the exporter's lifetime so later batches do not repeat the rejection.
     */
    private ?Compression $compression;
    private readonly array $headers;
    private readonly float $timeout;
    private readonly int $retryDelay;
    private readonly int $maxAttempts;
    private readonly int $maxConcurrency;
    private readonly int $maxRequestBodySize;
    private readonly int $maxResponseBodySize;
    private readonly Semaphore $semaphore;
    private readonly LoggerInterface $logger;

    /** @var array<int, Future> */
    private array $pending = [];

    private readonly string $responseClass;
    private readonly string $acceptEncoding;

    private readonly UpDownCounterInterface $inflight;
    private readonly CounterInterface $exported;
    private readonly HistogramInterface $duration;
    private readonly array $attributes;

    private DeferredCancellation $shutdown;
    private bool $closed = false;

    /**
     * @param string<R> $responseClass
     */
    public function __construct(
        string $responseClass,
        HttpClient $client,
        UriInterface $endpoint,
        ProtobufFormat $format,
        #[ExpectedValues(values: ['gzip', 'zstd', null])]
        ?string $compression,
        array $headers,
        float $timeout,
        int $retryDelay,
        int $maxAttempts,
        int $maxConcurrency,
        int $maxRequestBodySize,
        int $maxResponseBodySize,
        LoggerInterface $logger,
        UpDownCounterInterface $inflight,
        CounterInterface $exported,
        HistogramInterface $duration,
        string $type,
        string $name,
    ) {
        $this->compression = match ($compression) {
            null => null,
            'gzip' => new GzipCompression(),
            'zstd' => new ZstdCompression(),
            default => throw new InvalidArgumentException(sprintf('Compression ("%s") must be "gzip", "zstd" or null', $compression)),
        };
        if ($timeout < 0) {
            throw new InvalidArgumentException(sprintf('Timeout (%s) must be greater than or equal to zero', $timeout));
        }
        if ($retryDelay < 0) {
            throw new InvalidArgumentException(sprintf('Retry delay (%d) must be greater than or equal to zero', $retryDelay));
        }
        if ($maxAttempts < 1) {
            throw new InvalidArgumentException(sprintf('Maximum attempts (%d) must be greater than zero', $maxAttempts));
        }
        if ($maxConcurrency <= 0) {
            throw new InvalidArgumentException(sprintf('Maximum concurrency (%d) must be greater than zero', $maxConcurrency));
        }
        if ($maxRequestBodySize < 0) {
            throw new InvalidArgumentException(sprintf('Maximum request body size (%d) must be greater than or equal to zero', $maxRequestBodySize));
        }
        if ($maxResponseBodySize < 0) {
            throw new InvalidArgumentException(sprintf('Maximum response body size (%d) must be greater than or equal to zero', $maxResponseBodySize));
        }

        $encodings = [];
        if (function_exists('inflate_init')) {
            $encodings[] = 'gzip';
        }
        if (function_exists('zstd_uncompress_init')) {
            $encodings[] = 'zstd';
        }
        $encodings[] = 'identity';

        $this->responseClass = $responseClass;
        $this->client = $client;
        $this->endpoint = $endpoint;
        $this->format = $format;
        $this->acceptEncoding = implode(', ', $encodings);
        $this->headers = self::withoutOwnedHeaders($headers, $logger);
        $this->timeout = $timeout;
        $this->retryDelay = $retryDelay;
        $this->maxAttempts = $maxAttempts;
        $this->maxConcurrency = $maxConcurrency;
        $this->maxRequestBodySize = $maxRequestBodySize;
        $this->maxResponseBodySize = $maxResponseBodySize;
        $this->semaphore = new LocalSemaphore();
        $this->logger = $logger;
        $this->inflight = $inflight;
        $this->exported = $exported;
        $this->duration = $duration;
        $this->shutdown = new DeferredCancellation();

        $this->attributes = [
            'otel.component.name' => $name,
            'otel.component.type' => $type,
            'server.address' => $endpoint->getHost(),
            'server.port' => $endpoint->getPort() ?? match ($endpoint->getScheme()) {
                'https' => 443,
                'http' => 80,
                default => null,
            },
        ];
    }

    /**
     * @param iterable<T> $batch
     * @param ProtobufFormat $format
     * @return RequestPayload<P>
     */
    protected abstract function convertPayload(iterable $batch, ProtobufFormat $format): RequestPayload;

    /**
     * @param R $message
     */
    protected abstract function convertResponse(Message $message): ?PartialSuccess;

    /**
     * @param iterable<T> $batch
     * @return Future<bool>
     */
    public function export(iterable $batch, ?Cancellation $cancellation = null): Future {
        if ($this->closed) {
            return Future::complete(false);
        }

        $payload = $this->convertPayload($batch, $this->format);
        if (!$count = $payload->items) {
            return Future::complete(true);
        }

        unset($batch);
        $body = Serializer::serialize($payload->message, $this->format);
        unset($payload);

        try {
            $request = $this->prepareRequest($body);
        } catch (Throwable $e) {
            // OTLP 1.12.0 §OTLP/HTTP Request: "If the limit is exceeded, the client MUST NOT make the
            // request and SHOULD record the fact that the request was discarded." Nothing was sent and no
            // answer received: no operation to measure, no status code.
            $attributes = $this->attributes;
            $attributes['error.type'] = $e::class;

            $this->exported->add($count, $attributes);
            $this->logger->warning('Export failure: {exception}', ['exception' => $e, ...$attributes]);

            throw $e;
        }

        $cancellation = $this->cancellation($cancellation);
        $cancellation = Cancellations::withTimeout($this->timeout, $cancellation);

        unset($body);
        assert($this->semaphore->availablePermits($this->maxConcurrency), 'Export() should not be be called concurrently with other Export calls for the same exporter instance.');
        $this->semaphore->acquire(PHP_INT_MAX);

        $future = async(function(Request $request, Cancellation $cancellation) use ($count): bool {
            $this->inflight->add($count, $this->attributes);

            $start = hrtime(true);
            try {
                $response = $this->sendRequest($request, $cancellation);
                unset($request);

                $payload = $this->decodeResponseBody($response, $cancellation);
                $message = new $this->responseClass();
                Serializer::hydrate($message, $payload, $this->format);
                unset($payload, $cancellation);

                $this->duration->record((hrtime(true) - $start) / 1e9, ['http.response.status_code' => $response->getStatus(), ...$this->attributes]);
            } catch (Throwable $e) {
                $attributes = $this->attributes;
                $attributes['error.type'] = $e::class;
                if ($e instanceof HttpException && $e->getCode()) {
                    $attributes['error.type'] = $e->getCode();
                    $attributes['http.response.status_code'] = $e->getCode();
                }
                $this->duration->record((hrtime(true) - $start) / 1e9, $attributes);
                $this->exported->add($count, $attributes);
                $this->logger->warning('Export failure: {exception}', ['exception' => $e, ...$attributes]);

                return false;
            } finally {
                $this->inflight->add(-$count, $this->attributes);
            }

            $partialSuccess = $this->convertResponse($message) ?? new PartialSuccess('');

            $this->exported->add($count - $partialSuccess->rejectedItems, $this->attributes);
            if ($partialSuccess->rejectedItems) {
                $this->exported->add($partialSuccess->rejectedItems, ['error.type' => 'rejected', ...$this->attributes]);
            }

            if ($partialSuccess->rejectedItems || $partialSuccess->errorMessage) {
                $this->logger->warning('Export partial success with warnings/suggestions', ['rejected_items' => $partialSuccess->rejectedItems, 'error_message' => $partialSuccess->errorMessage]);
            }

            return true;
        }, $request, $cancellation);

        $suspension = EventLoop::getSuspension();
        $id = array_key_last($this->pending) + 1;
        $this->pending[$id] = $future->finally(function() use ($id, &$suspension): void {
            unset($this->pending[$id]);
            $this->semaphore->release();

            try {
                $suspension?->resume();
            } catch (Throwable) {}
        });

        unset($request, $cancellation);
        if ($this->semaphore->acquire($this->maxConcurrency)) {
            $this->semaphore->release();
        }
        $suspension = null;

        return $future;
    }

    public function shutdown(?Cancellation $cancellation = null): bool {
        if ($this->closed) {
            return false;
        }

        $this->closed = true;
        $cancellationId = $cancellation?->subscribe($this->shutdown->cancel(...));
        foreach (Future::iterate($this->pending, $cancellation) as $ignored) {}

        $cancellation?->unsubscribe($cancellationId);

        return true;
    }

    public function forceFlush(?Cancellation $cancellation = null): bool {
        if ($this->closed) {
            return false;
        }

        foreach (Future::iterate($this->pending, $cancellation) as $ignored) {}

        return true;
    }

    /**
     * @throws StreamException
     */
    private function decodeResponseBody(Response $response, Cancellation $cancellation): string {
        $encoding = $response->getHeader('content-encoding') ?? 'identity';
        $limit = $this->maxResponseBodySize;

        $body = $response->getBody();
        $payload = '';
        $raw = 0;

        try {
            $compression = match (strtolower($encoding)) {
                'identity' => new IdentityCompression(),
                'gzip' => new GzipCompression(),
                'zstd' => new ZstdCompression(),
                default => throw new StreamException(sprintf('Unsupported compression encoding: %s', $encoding)),
            };
        } catch (InvalidArgumentException $e) {
            throw new StreamException($e->getMessage(), $e->getCode(), $e);
        }

        $context = $compression->uncompressInit();
        while (($chunk = $body->read($cancellation)) !== null) {
            $raw += strlen($chunk);
            if ($raw > $limit) {
                throw new BufferException($payload, sprintf('Buffer length limit of %d bytes exceeded', $limit));
            }

            foreach (str_split($chunk, self::DECODE_SLICE_SIZE) as $slice) {
                $payload .= $compression->uncompressAdd($context, $slice);
                if (strlen($payload) > $limit) {
                    throw new BufferException($payload, sprintf('Buffer length limit of %d bytes exceeded', $limit));
                }
            }
            unset($chunk);
        }

        $payload .= $compression->uncompressFinish($context);

        if (strlen($payload) > $limit) {
            throw new BufferException($payload, sprintf('Buffer length limit of %d bytes exceeded', $limit));
        }

        return $payload;
    }

    /**
     * Drops the caller's {@see self::OWNED_HEADERS} and warns about them instead of throwing, so an
     * existing `OTEL_EXPORTER_OTLP_HEADERS` keeps working. A caller that names one field under two
     * spellings is reported once, and the last one wins.
     */
    private static function withoutOwnedHeaders(array $headers, LoggerInterface $logger): array {
        $owned = [];
        $spelling = [];

        foreach ($headers as $header => $value) {
            $name = strtolower((string) $header);
            if (in_array($name, self::OWNED_HEADERS, true)) {
                $owned[] = $header;
                unset($headers[$header]);

                continue;
            }

            if (isset($spelling[$name])) {
                $logger->warning(sprintf(
                    'OTLP request header configured twice with different spelling ("%s" and "%s"), the last one wins',
                    $spelling[$name],
                    $header,
                ));
            }
            $spelling[$name] = $header;
        }

        if ($owned !== []) {
            $logger->warning(sprintf('OTLP request headers owned by the exporter are ignored: %s', implode(', ', $owned)));
        }

        return $headers;
    }

    private function prepareRequest(string $payload): Request {
        $payloadSize = strlen($payload);
        $request = new Request($this->endpoint, 'POST');
        $request->setHeader('user-agent', self::userAgent());
        $request->setHeader('content-type', Serializer::contentType($this->format));
        $request->setHeader('accept-encoding', $this->acceptEncoding);
        if ($this->compression) {
            $payload = $this->compression->compress($payload);
            $request->setHeader('content-encoding', $this->compression->name());
        }
        foreach ($this->headers as $header => $value) {
            $request->setHeader((string) $header, $value);
        }
        $request->setBody($payload);
        $request->setAttribute('url.template', $this->endpoint->getPath());

        if ($payloadSize > $this->maxRequestBodySize) {
            throw new InvalidRequestException($request, sprintf('Maximum request size of %d bytes exceeded', $this->maxRequestBodySize));
        }

        return $request;
    }

    /**
     * `maxAttempts` counts the requests made in total, the first one included: `maxAttempts: 1` sends
     * the batch once and never retries. The other bound on the repeats is the OTLP Exporter
     * specification's §Retry requirement: {@see self::export()} creates the export-timeout cancellation
     * once and passes that one cancellation to every attempt and to `delay()`, so a destination that
     * keeps answering retryably is stopped by the export deadline as well.
     *
     * @throws HttpException
     */
    private function sendRequest(Request $request, Cancellation $cancellation): Response {
        $r = $request;
        $c = $cancellation;
        unset($request, $cancellation);

        for ($attempts = 0;;) {
            $response = null;
            try {
                $response = $this->client->request(clone $r, $c);

                if ($response->getStatus() >= 200 && $response->getStatus() < 300) {
                    return $response;
                }

                $e = new HttpException($response->getReason(), $response->getStatus());

                // OTEP 5321: a receiver that does not support the request's Content-Encoding MUST
                // reject it with 415, and an exporter using zstd MUST retry the batch once with gzip
                // when and only when the status is 415.
                if ($response->getStatus() === 415 && $r->getHeader('content-encoding') === 'zstd') {
                    $this->logger->warning('Receiver rejected zstd compression with HTTP 415, retrying the batch with gzip; the downgrade persists for this exporter', ['exception' => $e]);

                    $zstd = new ZstdCompression();
                    $context = $zstd->uncompressInit();
                    $body = buffer($r->getBody()->getContent());
                    $raw = $zstd->uncompressAdd($context, $body);
                    $raw .= $zstd->uncompressFinish($context);

                    $this->compression = new GzipCompression();
                    $r = $this->prepareRequest($raw);

                    unset($zstd, $context, $body, $raw);
                    continue;
                }

                // OTLP 1.12.0 §Retryable Response Codes: 408, 429, 502, 503 and 504 SHOULD be retried,
                // "All other `4xx` or `5xx` response status codes MUST NOT be retried"; a status outside
                // 4xx/5xx is no failure OTLP defines.
                if ($response->getStatus() >= 400 && $response->getStatus() < 600 && !in_array($response->getStatus(), [408, 429, 502, 503, 504], true)) {

                    throw $e;
                }

                $this->logger->info('Retryable HTTP status during export {exception}', ['exception' => $e, 'status' => $response->getStatus(), 'retry' => $attempts]);
            } catch (SocketException | Http2ConnectionException | CancelledException $e) {
                $this->logger->info('Retryable exception during export {exception}', ['exception' => $e, 'retry' => $attempts]);
            }

            if (++$attempts === $this->maxAttempts) {
                throw $e;
            }

            $delay = $this->retryDelay << $attempts - 1;
            $delay = mt_rand($delay >> 1, $delay) / 1000;
            $delay = max($delay, $this->parseRetryAfter($response));

            unset($response);
            try {
                delay($delay, cancellation: $c);
            } catch (CancelledException) {
                throw $e;
            }

            unset($e);
        }
    }

    private function parseRetryAfter(?Response $response): int {
        if (!$retryAfter = $response?->getHeader('retry-after')) {
            return 0;
        }

        $retryAfter = trim($retryAfter, " \t");
        if ($retryAfter === (string) (int) $retryAfter) {
            return (int) $retryAfter;
        }

        if (($time = strtotime($retryAfter)) !== false) {
            return $time - time();
        }

        return 0;
    }

    private function cancellation(?Cancellation $cancellation): Cancellation {
        return $cancellation
            ? new CompositeCancellation(
                $cancellation,
                $this->shutdown->getCancellation(),
            )
            : $this->shutdown->getCancellation();
    }

    private static function userAgent(): string {
        return 'TBachert-OTLP-Exporter-PHP/' . InstalledVersions::getPrettyVersion('tbachert/otel-sdk-otlpexporter');
    }
}
