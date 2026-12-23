//! Microbenchmarks of the hot path: hashing, compression, framing, scheduling.
//! End-to-end throughput against other tools is measured by `scripts/benchmark.sh`.

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use shift::base::{plan_ranges, FileRange, RangeQueue};
use shift::compression::{compress, compress_if_worthwhile, decompress_into};
use shift::transfer::framing::{read_data, read_header, write_data};

const MIB: usize = 1024 * 1024;

fn noise(len: usize) -> Vec<u8> {
    let mut v = vec![0; len];
    blake3::Hasher::new().finalize_xof().fill(&mut v);
    v
}

fn hashing(c: &mut Criterion) {
    let mut g = c.benchmark_group("blake3");
    for size in [64 * 1024, MIB, 4 * MIB] {
        let data = noise(size);
        g.throughput(Throughput::Bytes(size as u64));
        g.bench_with_input(BenchmarkId::new("one_thread", size), &data, |b, d| b.iter(|| blake3::hash(black_box(d))));
        g.bench_with_input(BenchmarkId::new("rayon", size), &data, |b, d| {
            b.iter(|| blake3::Hasher::new().update_rayon(black_box(d)).finalize())
        });
    }
}

fn compression(c: &mut Criterion) {
    let mut g = c.benchmark_group("lz4_1MiB");
    g.throughput(Throughput::Bytes(MIB as u64));
    let text: Vec<u8> = (0..MIB).map(|i| b"shift moves files "[(i * i / 97) % 18]).collect();
    let random = noise(MIB);
    g.bench_function("compress_text", |b| b.iter(|| compress_if_worthwhile(black_box(&text))));
    g.bench_function("reject_random", |b| b.iter(|| compress_if_worthwhile(black_box(&random))));
    let packed = compress(&text).unwrap();
    let mut out = Vec::new();
    g.bench_function("decompress_text", |b| b.iter(|| decompress_into(black_box(&packed), MIB, &mut out).unwrap()));
}

fn framing(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
    let data = noise(MIB);
    let mut g = c.benchmark_group("framing_1MiB");
    g.throughput(Throughput::Bytes(MIB as u64));
    let mut wire = Vec::with_capacity(MIB + 64);
    g.bench_function("write", |b| {
        b.iter(|| {
            wire.clear();
            rt.block_on(write_data(&mut wire, 0, MIB, false, black_box(&data))).unwrap();
        })
    });
    let mut buf = Vec::new();
    g.bench_function("read", |b| {
        b.iter(|| {
            rt.block_on(async {
                let mut r = &wire[..];
                let (_, len) = read_header(&mut r).await.unwrap().unwrap();
                read_data(&mut r, len, FileRange::new(0, MIB as u64), &mut buf).await.unwrap()
            })
        })
    });
}

fn scheduling(c: &mut Criterion) {
    c.bench_function("plan_and_drain_10GiB", |b| {
        b.iter(|| {
            let q = RangeQueue::new(plan_ranges(black_box(10 << 30)));
            while let Some(r) = q.pop() {
                black_box(r);
            }
        })
    });
}

criterion_group!(benches, hashing, compression, framing, scheduling);
criterion_main!(benches);
