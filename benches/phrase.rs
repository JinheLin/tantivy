use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use tantivy::query::{EnableScoring, PhraseQuery, Query};
use tantivy::schema::{Schema, TEXT};
use tantivy::{doc, Index, IndexWriter, Term};

const CANDIDATES: u32 = 256;

fn bench_phrase(c: &mut Criterion) {
    let mut group = c.benchmark_group("phrase_slop_1");
    for (case, prefix, expected) in [("miss", "a x x b ", 0), ("hit", "a b ", CANDIDATES)] {
        for frequency in [1, 64, 4096] {
            let mut schema = Schema::builder();
            let field = schema.add_text_field("body", TEXT);
            let index = Index::create_in_ram(schema.build());
            let mut writer: IndexWriter = index.writer_with_num_threads(1, 50_000_000).unwrap();
            let text = format!("{prefix}{}", "c ".repeat(frequency));
            for _ in 0..CANDIDATES {
                writer.add_document(doc!(field => text.as_str())).unwrap();
            }
            // Keep c last in document-frequency order even when it occurs just once per document.
            writer.add_document(doc!(field => "c")).unwrap();
            writer.commit().unwrap();
            drop(writer);
            let searcher = index.reader().unwrap().searcher();
            assert_eq!(searcher.segment_readers().len(), 1);
            let segment = searcher.segment_reader(0);
            let terms = ["a", "b", "c"].map(|word| Term::from_field_text(field, word));
            let mut query = PhraseQuery::new(terms.to_vec());
            query.set_slop(1);

            for (mode, scoring) in [
                ("filter", EnableScoring::disabled_from_searcher(&searcher)),
                ("score", EnableScoring::enabled_from_searcher(&searcher)),
            ] {
                let weight = query.weight(scoring).unwrap();
                assert_eq!(weight.count(segment).unwrap(), expected);
                let id = BenchmarkId::new(format!("{case}/{mode}"), frequency);
                group.bench_function(id, |b| {
                    b.iter(|| {
                        let mut sum = 0.0;
                        weight
                            .for_each(segment, &mut |_, score| sum += score)
                            .unwrap();
                        sum
                    });
                });
            }
        }
    }
}

criterion_group!(benches, bench_phrase);
criterion_main!(benches);
