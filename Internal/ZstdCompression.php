<?php declare(strict_types=1);
namespace Nevay\OTelSDK\Otlp\Internal;

use Amp\ByteStream\StreamException;
use InvalidArgumentException;
use RuntimeException;
use function sprintf;

/**
 * @internal
 */
final class ZstdCompression implements Compression {

    public function __construct() {
        if (!function_exists('zstd_compress')) {
            throw new InvalidArgumentException('Compression ("zstd") requires ext-zstd (function zstd_compress() not available)');
        }
    }

    public function name(): string {
        return 'zstd';
    }

    public function compress(string $payload): string {
        // the extension's default level: OTEP 5321 leaves the compression level open
        $compressed = \zstd_compress($payload);
        if ($compressed === false) {
            throw new RuntimeException(sprintf('Compression ("%s") failed', $this->name()));
        }

        return $compressed;
    }

    public function uncompressInit(): mixed {
        $context = \zstd_uncompress_init();
        if ($context === false) {
            throw new StreamException('Invalid zstd response body');
        }

        return $context;
    }

    public function uncompressAdd(mixed $context, string $data): string {
        $decoded = \zstd_uncompress_add($context, $data);
        if ($decoded === false) {
            throw new StreamException('Invalid zstd response body');
        }

        return $decoded;
    }

    public function uncompressFinish(mixed $context): string {
        // a zstd decode completes with its frame; there is no finish step
        return '';
    }
}
