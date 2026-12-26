+++
title = "Encoding"
description = "How Chronix compresses time-series columns: Pcodec for every number, dictionaries for text, with measured bytes per value and the reasons."
weight = 60
aliases = ["/internals/encoding/", "/reference/encoding/", "/internals/encoding-adaptive/", "/internals/encoding-floats/", "/internals/encoding-integers/", "/internals/encoding-timestamps/", "/internals/encoding-dictionary/", "/explanation/encoding-floats/", "/explanation/encoding-integers-and-time/"]
+++

Chronix encodes every numeric column with **Pcodec** and every text column as a
**dictionary**, or plain where values rarely repeat. Everything is lossless, bit for
bit, and there is nothing to configure per column.

## What a value costs

Measured on one full row group of 65,536 rows:

| Column | Encoding | Plain | Encoded |
|---|---|---|---|
| Time, exactly every second | Pcodec | 8 bytes | 0.001 bytes |
| Time, with 10 ms of jitter | Pcodec | 8 bytes | 0.51 bytes |
| Voltage to a tenth, as `f64` | Pcodec | 8 bytes | 0.75 bytes |
| Energy register, as `Decimal` | Pcodec | 16 bytes | 0.93 bytes |
| A state such as `open` or `closed` | Dictionary | 6 bytes | 0.01 bytes |

A tag costs nothing per row: a segment stores each series' tags
[once](@/explanation/memtable-and-segments.md#the-segment-file).

These are single columns. Plan disk space with your own data, because the noisiest
column decides the size of the file: `chronix_segment_compression_ratio` reports it for
each segment written.

## Why one numeric codec

A meter reports `231.45`: the measured number is the integer 23145 with two decimals.
As a double, it is a binary fraction whose low bits look random, and the next reading
shares few of them. Codecs that XOR neighbouring doubles, such as
[Gorilla](https://www.vldb.org/pvldb/vol8/p1816-teller.pdf), save little on such data.

[Pcodec](https://arxiv.org/abs/2502.06112) finds the structure first and compresses
what remains:

1. **Mode.** It recognises that the values are multiples of 0.01, or integers with a
   common factor, and works on the integers.
2. **Delta.** It takes differences between neighbours when that helps, so a clock or a
   counter becomes a nearly constant column.
3. **Entropy coding.** It learns which ranges are common in this block and gives them
   short codes.

That covers what used to take a codec for each of timestamps, counters, gauges and
constants. One codec also means one decoder to secure, and no trial encoding: a flush
encodes each block once.

Values that are not decimals, such as the result of a sine, use their whole mantissa. No
lossless codec does much with them.

## Exact decimals

A `Decimal` column stores the scale once and compresses the mantissas as integers. A
column whose mantissas fit 64 bits costs what the same integers cost.

## Text

A dictionary stores each distinct string once and an index for every row; the indices
are integers and go through Pcodec. When more than half the values are distinct, the
strings are stored as they are.

## When nothing helps

A block that would not become at least 5 % smaller is stored plain.

## Block compression

`compression` applies LZ4 (the default) or Zstd to text, booleans and native histograms.
Numbers are already entropy-coded and are not compressed a second time, so the setting
matters only to a database with much text. `zstd_level` trades CPU at flush for size.

## Related

- [Memtable and segments](@/explanation/memtable-and-segments.md): where the blocks live
- [Performance tuning](@/guides/tune-performance.md)
- [`chronix-encoding`](https://docs.rs/chronix-encoding): the codecs as a crate
