<?php declare(strict_types=1);
namespace Nevay\OTelSDK\Otlp;

use Amp\Http\Client\HttpClient;
use Composer\InstalledVersions;
use Google\Protobuf\Internal\Message;
use InvalidArgumentException;
use JetBrains\PhpStorm\ExpectedValues;
use Nevay\OTelSDK\Metrics\Aggregation;
use Nevay\OTelSDK\Metrics\Aggregation\DefaultAggregation;
use Nevay\OTelSDK\Metrics\Data\Metric;
use Nevay\OTelSDK\Metrics\Data\Temporality;
use Nevay\OTelSDK\Metrics\InstrumentType;
use Nevay\OTelSDK\Metrics\MetricExporter;
use Nevay\OTelSDK\Metrics\TemporalityResolver;
use Nevay\OTelSDK\Otlp\Internal\MetricConverter;
use Nevay\OTelSDK\Otlp\Internal\OtlpGrpcExporter;
use Nevay\OTelSDK\Otlp\Internal\PartialSuccess;
use Nevay\OTelSDK\Otlp\Internal\RequestPayload;
use OpenTelemetry\API\Metrics\MeterProviderInterface;
use OpenTelemetry\API\Metrics\Noop\NoopMeterProvider;
use Opentelemetry\Proto\Collector\Metrics\V1\ExportMetricsServiceRequest;
use Opentelemetry\Proto\Collector\Metrics\V1\ExportMetricsServiceResponse;
use Psr\Http\Message\UriInterface;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use function sprintf;
use const PHP_INT_MAX;

/**
 * @implements OtlpGrpcExporter<Metric, ExportMetricsServiceRequest, ExportMetricsServiceResponse>
 */
final class OtlpGrpcMetricExporter extends OtlpGrpcExporter implements MetricExporter {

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
        private readonly TemporalityResolver $temporalityResolver = OtlpTemporality::Cumulative,
        private readonly Aggregation $aggregation = new DefaultAggregation(),
        MeterProviderInterface $meterProvider = new NoopMeterProvider(),
        LoggerInterface $logger = new NullLogger(),
        ?string $name = null,
    ) {
        if ($endpoint->getPath() !== '') {
            throw new InvalidArgumentException(sprintf('gRPC endpoint ("%s") must not contain path', $endpoint));
        }

        $type = 'otlp_grpc_metric_exporter';
        $name ??= $type . '/' . ++self::$instanceCounter;

        $version = InstalledVersions::getPrettyVersion('tbachert/otel-sdk-otlpexporter');
        $meter = $meterProvider->getMeter('com.tobiasbachert.otel.sdk.otlpexporter', $version, 'https://opentelemetry.io/schemas/1.36.0');

        $inflight = $meter->createUpDownCounter(
            'otel.sdk.exporter.metric_data_point.inflight',
            '{data_point}',
            'The number of metrics which were passed to the exporter, but that have not been exported yet (neither successful, nor failed)',
        );
        $exported = $meter->createCounter(
            'otel.sdk.exporter.metric_data_point.exported',
            '{data_point}',
            'The number of metrics for which the export has finished, either successful or failed',
        );
        $duration = $meter->createHistogram(
            'otel.sdk.exporter.operation.duration',
            's',
            'The duration of exporting a batch of telemetry records',
            advisory: ['ExplicitBucketBoundaries' => []],
        );

        parent::__construct(
            ExportMetricsServiceResponse::class,
            $client,
            $endpoint->withPath('/opentelemetry.proto.collector.metrics.v1.MetricsService/Export'),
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
            MetricConverter::convert($batch, $format, $count),
            $count,
        );
    }

    protected function convertResponse(Message $message): ?PartialSuccess {
        if (!$partialSuccess = $message->getPartialSuccess()) {
            return null;
        }

        return new PartialSuccess(
            $partialSuccess->getErrorMessage(),
            $partialSuccess->getRejectedDataPoints(),
        );
    }

    public function resolveTemporality(InstrumentType $instrumentType): Temporality {
        return $this->temporalityResolver->resolveTemporality($instrumentType);
    }

    public function resolveAggregation(InstrumentType $instrumentType): Aggregation {
        return $this->aggregation;
    }
}
