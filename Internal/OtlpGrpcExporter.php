<?php declare(strict_types=1);
namespace Nevay\OTelSDK\Otlp\Internal;

use Amp\ByteStream\BufferException;
use Amp\ByteStream\ReadableStream;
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
use function explode;
use function function_exists;
use function hrtime;
use function implode;
use function in_array;
use function max;
use function mt_rand;
use function pack;
use function preg_replace;
use function sprintf;
use function str_split;
use function strlen;
use function strtolower;
use function strtotime;
use function strtoupper;
use function substr;
use function time;
use function trim;
use function unpack;
use const PHP_INT_MAX;

/**
 * @internal
 *
 * @template T
 * @template P of Message
 * @template R of Message
 * @implements Exporter<T>
 */
abstract class OtlpGrpcExporter implements Exporter {

    /**
     * Headers the exporter takes over from the caller's `headers` option: `content-type`,
     * `user-agent`, and the `grpc-encoding`, `grpc-accept-encoding` and `grpc-timeout` of a call.
     * No OTLP text names any header as non-overridable - the `Headers` option is unqualified - so
     * this list is our own policy, justified by the wire format alone: the Content-Type MUST match
     * the encoded payload, the gRFC Call-Definition fields are single-valued, and a name starting
     * with `grpc-` is reserved for the transport and not to be used as Custom-Metadata. The
     * `grpc-timeout` is owned but never sent, because the deadline is enforced by cancelling the call.
     *
     * @var list<string>
     */
    private const OWNED_HEADERS = [
        'content-type',
        'grpc-accept-encoding',
        'grpc-encoding',
        'grpc-timeout',
        'user-agent',
    ];

    /**
     * Neither `\inflate_add()` nor `\zstd_uncompress_add()` can cap what a single call allocates,
     * so each iteration's input is fed to the decoder in slices of this size and the decoded bound
     * is checked after every slice: the peak stays at the limit plus one slice's worth of
     * expansion.
     */
    private const DECODE_SLICE_SIZE = 8192;

    private readonly HttpClient $client;
    private readonly UriInterface $endpoint;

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
    private readonly ?string $acceptEncoding;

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

        $this->responseClass = $responseClass;
        $this->client = $client;
        $this->endpoint = $endpoint;
        $this->acceptEncoding = $encodings === [] ? null : implode(', ', $encodings);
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

        $payload = $this->convertPayload($batch, ProtobufFormat::Protobuf);
        if (!$count = $payload->items) {
            return Future::complete(true);
        }

        unset($batch);
        $body = Serializer::serialize($payload->message, ProtobufFormat::Protobuf);
        unset($payload);

        try {
            $request = $this->prepareRequest($body);
        } catch (Throwable $e) {
            // OTLP 1.12.0 §OTLP/gRPC Request: "If the limit is exceeded, the client MUST NOT make the
            // request and SHOULD record the fact that the request was discarded." Nothing was sent and no
            // call was made: no operation to measure, no grpc-status.
            $attributes = $this->attributes;
            $attributes['error.type'] = $e::class;

            $this->exported->add($count, $attributes);
            $this->logger->warning('Export failure: {exception}', ['exception' => $e, ...$attributes]);

            throw $e;
        }

        $cancellation = $this->cancellation($cancellation);
        $cancellation = Cancellations::withTimeout($this->timeout, $cancellation);

        assert($this->semaphore->availablePermits($this->maxConcurrency), 'Export() should not be be called concurrently with other Export calls for the same exporter instance.');
        $this->semaphore->acquire(PHP_INT_MAX);

        $future = async(function(Request $request, Cancellation $cancellation) use ($count): bool {
            $this->inflight->add($count, $this->attributes);

            $start = hrtime(true);
            try {
                $response = $this->sendRequest($request, $cancellation);
                unset($request);

                $payload = self::decodeGrpcStream($response->getBody(), $response->getHeader('grpc-encoding'), $cancellation, $this->maxResponseBodySize);
                $message = new $this->responseClass();
                Serializer::hydrate($message, $payload, ProtobufFormat::Protobuf);
                unset($payload, $cancellation);

                $this->duration->record((hrtime(true) - $start) / 1e9, ['rpc.status_code' => 'OK', ...$this->attributes]);
            } catch (Throwable $e) {
                $attributes = $this->attributes;
                $attributes['error.type'] = $e::class;
                if ($e instanceof GrpcException) {
                    $status = strtoupper(preg_replace('/([a-z])([A-Z])/', '\1_\2', $e->status->name));
                    $attributes['error.type'] = $status;
                    $attributes['rpc.status_code'] = $status;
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
    public static function decodeGrpcStream(ReadableStream $body, ?string $encoding, ?Cancellation $cancellation = null, int $limit = PHP_INT_MAX): string {
        $buffer = '';
        while (strlen($buffer) < 5 && ($data = $body->read($cancellation)) !== null) {
            $buffer .= $data;
        }
        if (strlen($buffer) < 5) {
            throw new StreamException('Invalid gRPC payload, no gRPC prefix detected');
        }

        $prefix = unpack('Ccompressed/Nlength', $buffer);
        $length = $prefix['length'];
        $buffer = substr($buffer, 5);
        $payload = '';

        // An uncompressed frame carries an identity message whatever the header says - the
        // flag, not the encoding, decides when no coding is in play - so every frame runs the
        // same slice-bounded loop through the Compression interface, identity included
        $encoding = $prefix['compressed'] ? ($encoding ?? '') : 'identity';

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
        do {
            foreach (str_split(substr($buffer, 0, $length), self::DECODE_SLICE_SIZE) as $slice) {
                $payload .= $compression->uncompressAdd($context, $slice);
                if (strlen($payload) > $limit) {
                    throw new BufferException($payload, sprintf('Buffer length limit of %d bytes exceeded', $limit));
                }
            }
            $length -= strlen($buffer);
            unset($buffer);
        } while ($length > 0 && strlen($payload) <= $limit && ($buffer = $body->read($cancellation)) !== null);

        $payload .= $compression->uncompressFinish($context);

        if (strlen($payload) > $limit) {
            throw new BufferException($payload, sprintf('Buffer length limit of %d bytes exceeded', $limit));
        }
        if ($length > 0) {
            throw new BufferException($payload, sprintf('Invalid gRPC payload, expected %d more bytes', $length));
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
        /** @noinspection PhpParamsInspection */
        $request->setProtocolVersions(['2']);
        $request->setHeader('user-agent', self::userAgent());
        $request->setHeader('content-type', 'application/grpc+proto');
        if ($this->acceptEncoding !== null) {
            $request->setHeader('grpc-accept-encoding', $this->acceptEncoding);
        }

        $compressed = $this->compression !== null;
        if ($compressed) {
            $payload = $this->compression->compress($payload);
            $request->setHeader('grpc-encoding', $this->compression->name());
        }
        foreach ($this->headers as $header => $value) {
            $request->setHeader((string) $header, $value);
        }

        $prefix = pack('CN', +$compressed, strlen($payload));
        $request->setBody($prefix . $payload);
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
                $trailers = $response->getTrailers()->await($c);

                $status = $trailers->hasHeader('grpc-status')
                    ? GrpcStatus::tryFrom(+$trailers->getHeader('grpc-status')) ?? GrpcStatus::Unknown
                    : match ($response->getStatus()) {
                        // https://github.com/grpc/grpc/blob/v1.86.0/doc/http-grpc-status-mapping.md
                        400 => GrpcStatus::Internal,
                        401 => GrpcStatus::Unauthenticated,
                        403 => GrpcStatus::PermissionDenied,
                        404 => GrpcStatus::Unimplemented,
                        429,
                        502,
                        503,
                        504 => GrpcStatus::Unavailable,
                        default => GrpcStatus::Unknown,
                    };

                if ($status === GrpcStatus::Ok) {
                    return $response;
                }
                $retryable = match ($status) {
                    GrpcStatus::Cancelled,
                    GrpcStatus::DeadlineExceeded,
                    GrpcStatus::Aborted,
                    GrpcStatus::OutOfRange,
                    GrpcStatus::Unavailable,
                    GrpcStatus::DataLoss,
                        => true,
                    default => false,
                };

                $e = new GrpcException($status, $trailers->getHeader('grpc-message'));

                // OTEP 5321, gRPC compression (https://grpc.io/docs/guides/compression): a server that does
                // not support a request's compression answers UNIMPLEMENTED and lists its accepted encodings
                // in a grpc-accept-encoding response header; an UNIMPLEMENTED while the request's own
                // encoding is listed is unrelated to compression, so downgrade only when zstd is absent.
                if ($status === GrpcStatus::Unimplemented && $r->getHeader('grpc-encoding') === 'zstd' && !self::acceptsEncoding($response->getHeader('grpc-accept-encoding'), 'zstd')) {
                    $this->logger->warning('Receiver rejected zstd compression with gRPC status UNIMPLEMENTED, retrying the batch with gzip; the downgrade persists for this exporter', ['exception' => $e]);

                    $zstd = new ZstdCompression();
                    $context = $zstd->uncompressInit();
                    $body = buffer($r->getBody()->getContent());
                    $frame = unpack('Cflag/Nlength', $body);
                    $raw = $zstd->uncompressAdd($context, substr($body, 5, $frame['length']));
                    $raw .= $zstd->uncompressFinish($context);

                    $this->compression = new GzipCompression();
                    $r = $this->prepareRequest($raw);

                    unset($zstd, $context, $body, $frame, $raw);
                    continue;
                }

                if (!$retryable) {
                    throw $e;
                }
                $this->logger->info('Retryable gRPC status during export {exception}', ['exception' => $e, 'status' => $status->name, 'retry' => $attempts]);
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

    /**
     * Whether a `grpc-accept-encoding` list - a comma-separated field value - names an encoding.
     */
    private static function acceptsEncoding(?string $acceptEncoding, string $encoding): bool {
        if ($acceptEncoding === null) {
            return false;
        }

        foreach (explode(',', strtolower($acceptEncoding)) as $candidate) {
            if (trim($candidate, " \t") === $encoding) {
                return true;
            }
        }

        return false;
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
