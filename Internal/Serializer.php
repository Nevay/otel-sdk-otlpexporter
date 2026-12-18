<?php declare(strict_types=1);
namespace Nevay\OTelSDK\Otlp\Internal;

use Google\Protobuf\Internal\Message;
use Nevay\OTelSDK\Otlp\ProtobufFormat;
use function phpversion;
use function version_compare;

/**
 * @internal
 */
final class Serializer {

    public static function contentType(ProtobufFormat $format): string {
        return match ($format) {
            ProtobufFormat::Protobuf => 'application/x-protobuf',
            ProtobufFormat::Json => 'application/json',
        };
    }

    public static function serialize(Message $message, ProtobufFormat $format): string {
        return match ($format) {
            // https://github.com/protocolbuffers/protobuf/pull/27874 since 5.36
            ProtobufFormat::Protobuf => self::protobufExtensionTakesLimit()
                ? $message->serializeToString(65535)
                : $message->serializeToString(),
            // https://github.com/protocolbuffers/protobuf/pull/12707 since 4.31.
            // OTLP 1.12.0 §JSON Protobuf encoding requires enum fields as integers, which
            // ALWAYS_PRINT_ENUMS_AS_INTS provides:
            // https://github.com/open-telemetry/opentelemetry-proto/blob/v1.12.0/docs/specification.md#json-protobuf-encoding
            // @see https://github.com/open-telemetry/opentelemetry-php/issues/978
            ProtobufFormat::Json => $message->serializeToJsonString(\Google\Protobuf\PrintOptions::ALWAYS_PRINT_ENUMS_AS_INTS),
        };
    }

    private static function protobufExtensionTakesLimit(): bool {
        static $takesLimit = null;

        return $takesLimit ??= ($v = phpversion('protobuf')) === false || version_compare($v, '5.36.0', '>=');
    }

    public static function hydrate(Message $message, string $payload, ProtobufFormat $format): void {
        match ($format) {
            ProtobufFormat::Protobuf => $message->mergeFromString($payload),
            ProtobufFormat::Json => $message->mergeFromJsonString($payload, true),
        };
    }
}
