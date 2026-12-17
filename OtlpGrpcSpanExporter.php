<?php declare(strict_types=1);
namespace Nevay\OTelSDK\Otlp;

use Amp\Http\Client\HttpClient;
use Composer\InstalledVersions;
use Google\Protobuf\Internal\Message;
use InvalidArgumentException;
use JetBrains\PhpStorm\ExpectedValues;
use Nevay\OTelSDK\Otlp\Internal\OtlpGrpcExporter;
use Nevay\OTelSDK\Otlp\Internal\PartialSuccess;
use Nevay\OTelSDK\Otlp\Internal\RequestPayload;
use Nevay\OTelSDK\Otlp\Internal\SpanConverter;
use Nevay\OTelSDK\Trace\ReadableSpan;
use Nevay\OTelSDK\Trace\SpanExporter;
use OpenTelemetry\API\Metrics\MeterProviderInterface;
use OpenTelemetry\API\Metrics\Noop\NoopMeterProvider;
use Opentelemetry\Proto\Collector\Trace\V1\ExportTraceServiceRequest;
use Opentelemetry\Proto\Collector\Trace\V1\ExportTraceServiceResponse;
use Psr\Http\Message\UriInterface;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use function sprintf;
use const PHP_INT_MAX;

/**
 * @implements OtlpGrpcExporter<ReadableSpan, ExportTraceServiceRequest, ExportTraceServiceResponse>
 */
final class OtlpGrpcSpanExporter extends OtlpGrpcExporter implements SpanExporter {

    private static int $instanceCounter = -1;

    /**
     * @param int<1, max> $maxAttempts maximum number of requests made for one export,
     *        the first attempt included; `1` sends the batch once without any retry
     */
    public function __construct(
        HttpClient $client,
        UriInterface $endpoint,
        #[ExpectedValues(values: ['gzip', 'zstd', null])]
        ?string $compression = null,
        array $headers = [],
        float $timeout = 10.,
        int $retryDelay = 5000,
        int $maxAttempts = 5,
        int $maxConcurrency = PHP_INT_MAX,
        int $maxRequestBodySize = 64 * 1024 * 1024,
        int $maxResponseBodySize = 4 * 1024 * 1024,
        MeterProviderInterface $meterProvider = new NoopMeterProvider(),
        LoggerInterface $logger = new NullLogger(),
        ?string $name = null,
    ) {
        if ($endpoint->getPath() !== '') {
            throw new InvalidArgumentException(sprintf('gRPC endpoint ("%s") must not contain path', $endpoint));
        }

        $type = 'otlp_grpc_span_exporter';
        $name ??= $type . '/' . ++self::$instanceCounter;

        $version = InstalledVersions::getPrettyVersion('tbachert/otel-sdk-otlpexporter');
        $meter = $meterProvider->getMeter('com.tobiasbachert.otel.sdk.otlpexporter', $version, 'https://opentelemetry.io/schemas/1.36.0');

        $inflight = $meter->createUpDownCounter(
            'otel.sdk.exporter.span.inflight',
            '{span}',
            'The number of spans which were passed to the exporter, but that have not been exported yet (neither successful, nor failed)',
        );
        $exported = $meter->createCounter(
            'otel.sdk.exporter.span.exported',
            '{span}',
            'The number of spans for which the export has finished, either successful or failed',
        );
        $duration = $meter->createHistogram(
            'otel.sdk.exporter.operation.duration',
            's',
            'The duration of exporting a batch of telemetry records',
            advisory: ['ExplicitBucketBoundaries' => []],
        );

        parent::__construct(
            ExportTraceServiceResponse::class,
            $client,
            $endpoint->withPath('/opentelemetry.proto.collector.trace.v1.TraceService/Export'),
            $compression,
            $headers,
            $timeout,
            $retryDelay,
            $maxAttempts,
            $maxConcurrency,
            $maxRequestBodySize,
            $maxResponseBodySize,
            $logger,
            $inflight,
            $exported,
            $duration,
            $type,
            $name,
        );
    }

    protected function convertPayload(iterable $batch, ProtobufFormat $format): RequestPayload {
        return new RequestPayload(
            SpanConverter::convert($batch, $format, $count),
            $count,
        );
    }

    protected function convertResponse(Message $message): ?PartialSuccess {
        if (!$partialSuccess = $message->getPartialSuccess()) {
            return null;
        }

        return new PartialSuccess(
            $partialSuccess->getErrorMessage(),
            $partialSuccess->getRejectedSpans(),
        );
    }
}
