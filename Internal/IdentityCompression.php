<?php declare(strict_types=1);
namespace Nevay\OTelSDK\Otlp\Internal;

/**
 * @internal
 */
final class IdentityCompression implements Compression {

    public function name(): string {
        return 'identity';
    }

    public function compress(string $payload): string {
        return $payload;
    }

    public function uncompressInit(): mixed {
        return null;
    }

    public function uncompressAdd(mixed $context, string $data): string {
        return $data;
    }

    public function uncompressFinish(mixed $context): string {
        return '';
    }
}
