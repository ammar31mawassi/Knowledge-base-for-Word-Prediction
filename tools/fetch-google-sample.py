"""Pull a bounded sample of the exact homework corpus using public HTTPS and Linux liblzo2."""

import argparse
import ctypes
from io import BytesIO
from pathlib import Path
import struct
from urllib.request import Request, urlopen


SOURCE = ("https://s3.us-east-1.amazonaws.com/datasets.elasticmapreduce/"
          "ngrams/books/20090715/eng-us-all/3gram/data")
KEY_CLASS = b"org.apache.hadoop.io.LongWritable"
VALUE_CLASS = b"org.apache.hadoop.io.Text"
LZO_CODEC = b"com.hadoop.compression.lzo.LzoCodec"
SYNC_ESCAPE = b"\xff" * 4
MAX_DOWNLOAD = 64 * 1024 * 1024


def read_exact(stream, size):
    data = stream.read(size)
    if len(data) != size:
        raise EOFError("The bounded source response ended inside a SequenceFile block.")
    return data


def read_vint(stream):
    first = struct.unpack("b", read_exact(stream, 1))[0]
    if first >= -112:
        return first
    negative = first < -120
    size = (-120 if negative else -112) - first
    value = int.from_bytes(read_exact(stream, size), "big")
    return ~value if negative else value


def read_blob(stream):
    size = read_vint(stream)
    if not 0 <= size <= MAX_DOWNLOAD:
        raise ValueError(f"Unexpected SequenceFile field length: {size}")
    return read_exact(stream, size)


def read_int(stream):
    return struct.unpack(">i", read_exact(stream, 4))[0]


def unpack_lzo(data, decompress):
    stream = BytesIO(data)
    uncompressed = bytearray()
    while stream.tell() < len(data):
        remaining = read_int(stream)
        if not 0 <= remaining <= MAX_DOWNLOAD:
            raise ValueError(f"Unexpected LZO block length: {remaining}")
        while remaining:
            compressed_length = read_int(stream)
            if not 0 < compressed_length <= len(data) - stream.tell():
                raise ValueError(f"Unexpected LZO chunk length: {compressed_length}")
            compressed = read_exact(stream, compressed_length)
            output = ctypes.create_string_buffer(remaining)
            size = ctypes.c_size_t(remaining)
            status = decompress(compressed, compressed_length, output, ctypes.byref(size), None)
            if status != 0 or not size.value:
                raise ValueError(f"LZO chunk decompression failed with status {status}.")
            uncompressed.extend(output.raw[:size.value])
            remaining -= size.value
    return bytes(uncompressed)


def extract(source, dest, preview, rows, decompress):
    magic = read_exact(source, 4)
    key_class, value_class = read_blob(source), read_blob(source)
    flags, codec = read_exact(source, 2), read_blob(source)
    if (magic, key_class, value_class, flags, codec) != (
        b"SEQ\x06", KEY_CLASS, VALUE_CLASS, b"\x01\x01", LZO_CODEC,
    ):
        raise ValueError("Unexpected source SequenceFile format.")
    for _ in range(read_int(source)):
        read_blob(source)
        read_blob(source)
    marker = read_exact(source, 16)
    sync = SYNC_ESCAPE + marker

    # Keep the original Writable keys and values in a codec-free SequenceFile.
    dest.write(magic + bytes([len(KEY_CLASS)]) + KEY_CLASS
               + bytes([len(VALUE_CLASS)]) + VALUE_CLASS + b"\x00" * 6 + marker)
    since_sync = 0
    written = 0
    while written < rows:
        if read_exact(source, len(sync)) != sync:
            raise ValueError("Unexpected SequenceFile sync marker.")
        block_rows = read_vint(source)
        if not 0 < block_rows <= MAX_DOWNLOAD // 8:
            raise ValueError(f"Unexpected number of rows in block: {block_rows}")
        key_lengths, keys, value_lengths, values = [
            unpack_lzo(read_blob(source), decompress) for _ in range(4)
        ]
        if key_lengths != b"\x08" * block_rows or len(keys) != 8 * block_rows:
            raise ValueError("Expected eight-byte LongWritable keys.")
        values = BytesIO(values)
        lengths = BytesIO(value_lengths)
        for index in range(min(block_rows, rows - written)):
            key = keys[index * 8:(index + 1) * 8]
            value_length = read_vint(lengths)
            if not 0 < value_length <= len(values.getbuffer()) - values.tell():
                raise ValueError(f"Unexpected Text field length: {value_length}")
            value = read_exact(values, value_length)
            if since_sync >= 100 * 1024:
                dest.write(sync)
                since_sync = 0
            dest.write(struct.pack(">ii", 8 + value_length, 8) + key + value)
            since_sync += 16 + value_length
            if written < 20:
                text = read_blob(BytesIO(value))
                preview.write(str(struct.unpack(">q", key)[0]).encode("ascii") + b"\t" + text + b"\n")
            written += 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1000000)
    parser.add_argument("--output", type=Path, default=Path("target/google-ngrams/us-trigrams.seq"))
    args = parser.parse_args()
    if not 1 <= args.rows <= 1000000:
        parser.error("--rows must be between 1 and 1,000,000")
    try:
        decompress = ctypes.CDLL("liblzo2.so.2").lzo1x_decompress_safe
    except OSError:
        parser.error("run in Linux or WSL with liblzo2 installed")
    decompress.argtypes = [ctypes.c_char_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.POINTER(ctypes.c_size_t),
                           ctypes.c_void_p]
    decompress.restype = ctypes.c_int
    args.output.parent.mkdir(parents=True, exist_ok=True)
    temp_output = args.output.with_suffix(".partial")
    preview = args.output.with_suffix(".preview.tsv")
    request = Request(SOURCE, headers={"Range": f"bytes=0-{MAX_DOWNLOAD - 1}"})
    with urlopen(request, timeout=60) as source:
        if source.status != 206 or not source.headers.get("Content-Range", "").startswith("bytes 0-"):
            parser.error("source did not honor the bounded range request")
        with temp_output.open("wb") as dest, preview.open("wb") as preview_file:
            extract(source, dest, preview_file, args.rows, decompress)
    temp_output.replace(args.output)
    print(f"Saved {args.rows:,} rows to {args.output}")
    print(f"Preview with original keys: {preview}")


if __name__ == "__main__":
    main()
