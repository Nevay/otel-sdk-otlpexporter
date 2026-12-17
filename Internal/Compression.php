<?php declare(strict_types=1);
namespace Nevay\OTelSDK\Otlp\Internal;

/**
 * The compression an OTLP exporter applies to its payload and decodes from its answers: `gzip` is
 * what OTLP 1.12.0 specifies, `zstd` the additive opt-in of OTEP 5321. The implementations are
 * selected by the exporters' `compression` option, and the `uncompress*` trio is what their
 * response decode loops drive: neither codec's add() call can cap what a single call allocates,
 * so the loops feed the decoder in bounded slices and check the decoded bound after every one.
 *
 * @internal
 */
interface Compression {

    public function name(): string;

    public function compress(string $payload): string;

    /**
     * @return mixed the decoder context `uncompressAdd()` and `uncompressFinish()` consume
     */
    public function uncompressInit(): mixed;

    public function uncompressAdd(mixed $context, string $data): string;

    public function uncompressFinish(mixed $context): string;
}
