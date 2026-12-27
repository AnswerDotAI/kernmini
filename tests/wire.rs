use kernmini::{Session, WireError, rfc3339};
use serde_json::json;
use std::time::{Duration, UNIX_EPOCH};

#[test]
fn signed_round_trip_and_replay() {
    let session = Session::new(b"secret".to_vec(), "kernel");
    let message = session.message("execute_request", json!({"code": "1+1"}), None);
    let frames = session.encode(&message).unwrap();
    let decoded = session.decode(frames.clone()).unwrap();
    assert_eq!(decoded.msg_type(), "execute_request");
    assert_eq!(decoded.content["code"], "1+1");
    assert!(matches!(session.decode(frames), Err(WireError::DuplicateSignature)));
}

#[test]
fn rfc3339_formats_utc_dates() {
    assert_eq!(rfc3339(UNIX_EPOCH), "1970-01-01T00:00:00.000000Z");
    assert_eq!(rfc3339(UNIX_EPOCH - Duration::from_secs(1)), "1970-01-01T00:00:00.000000Z");
    assert_eq!(rfc3339(UNIX_EPOCH + Duration::new(951_868_799, 42_000)), "2000-02-29T23:59:59.000042Z");
    assert_eq!(rfc3339(UNIX_EPOCH + Duration::new(1_709_210_096, 789_012_000)), "2024-02-29T12:34:56.789012Z");
    assert_eq!(rfc3339(UNIX_EPOCH + Duration::from_secs(4_107_542_399)), "2100-02-28T23:59:59.000000Z");
    assert_eq!(rfc3339(UNIX_EPOCH + Duration::from_secs(4_107_542_400)), "2100-03-01T00:00:00.000000Z");
    assert_eq!(rfc3339(UNIX_EPOCH + Duration::new(1_735_689_599, 999_999_999)), "2024-12-31T23:59:59.999999Z");
    assert_eq!(rfc3339(UNIX_EPOCH + Duration::from_secs(1_735_689_600)), "2025-01-01T00:00:00.000000Z");
}
