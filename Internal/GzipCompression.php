<?php declare(strict_types=1);
namespace Nevay\OTelSDK\Otlp\Internal;

use Amp\ByteStream\StreamException;
use InvalidArgumentException;
use RuntimeException;
use function sprintf;

/**
 * @internal
 */
final class GzipCompression implements Compression {

    public function __construct() {
        if (!function_exists('gzencode')) {
            throw new InvalidArgumentException('Compression ("gzip") requires ext-zlib (function gzencode() not available)');
        }
    }

    public function name(): string {
        return 'gzip';
    }

    public function compress(string $payload): string {
        $compressed = \gzencode($payload);
        if ($compressed === false) {
            throw new RuntimeException(sprintf('Compression ("%s") failed', $this->name()));
        }

        return $compressed;
    }

    public function uncompressInit(): mixed {
        return \inflate_init(\ZLIB_ENCODING_GZIP);
    }

    public function uncompressAdd(mixed $context, string $data): string {
        $decoded = \inflate_add($context, $data);
        if ($decoded === false) {
            throw new StreamException('Invalid gzip response body');
        }

        return $decoded;
    }

    public function uncompressFinish(mixed $context): string {
        $final = \inflate_add($context, '', \ZLIB_FINISH);
        if ($final === false) {
            throw new StreamException('Invalid gzip response body');
        }

        return $final;
    }
}
