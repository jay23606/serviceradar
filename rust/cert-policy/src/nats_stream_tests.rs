use super::{DEFAULT_MAX_AGE, DEFAULT_MAX_BYTES, apply_default_retention, uncovered_subjects};

#[test]
fn an_unlimited_stream_gets_the_default_size_and_age_bounds() {
    let mut config = async_nats::jetstream::stream::Config {
        name: "events".to_string(),
        ..Default::default()
    };
    assert!(
        apply_default_retention(&mut config),
        "an unlimited stream was left unchanged"
    );
    assert_eq!(config.max_bytes, DEFAULT_MAX_BYTES, "max_bytes");
    assert_eq!(config.max_age, DEFAULT_MAX_AGE, "max_age");
    assert_eq!(
        config.discard,
        async_nats::jetstream::stream::DiscardPolicy::Old,
        "discard"
    );
}

#[test]
fn only_a_pattern_that_matches_every_published_message_covers_the_subject() {
    for (stored, published, covered) in [
        ("logs.>", "logs.synthetic", true),
        ("logs.>", "logs.synthetic.>", true),
        ("logs.*", "logs.synthetic", true),
        ("logs.*", "logs.*", true),
        ("logs.synthetic", "logs.synthetic", true),
        // `>` needs at least one token after the prefix.
        ("logs.>", "logs", false),
        // One token cannot stand for a wildcard tail.
        ("logs.*", "logs.>", false),
        ("logs.*", "logs.synthetic.extra", false),
        ("logs.synthetic", "logs.*", false),
        ("logs.synthetic", "logs.other", false),
    ] {
        let uncovered = uncovered_subjects(&[stored.to_string()], &[published.to_string()]);
        assert_eq!(
            uncovered.is_empty(),
            covered,
            "stream subject {stored}, published subject {published}"
        );
    }
}
