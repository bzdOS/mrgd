// START_AI_HEADER
// MODULE: tests/all/read_elsewhere_test.rs
// PURPOSE: What changes beside the timeline (receipts, the fully-read marker,
//          typing, settings and tags) reaches another device of the user and
//          the others of the room as news: the token moves, one who waits is
//          woken, it is told once and nothing else with it.
// DEPENDENCIES: axum-test, serde_json, mrgd
// END_AI_HEADER

use axum::http::{HeaderName, HeaderValue};
use axum_test::{TestServer, Transport};
use mrgd::{router, AppState};
use serde_json::{json, Value};
use std::time::{Duration, Instant};

type Auth = (HeaderName, HeaderValue);

fn bearer(token: &Value) -> Auth {
    let value = HeaderValue::from_str(&format!("Bearer {}", token.as_str().expect("access_token"))).unwrap();
    (HeaderName::from_static("authorization"), value)
}

async fn call(server: &TestServer, method: &str, path: &str, who: &Auth, body: Value) -> Value {
    let path = format!("/_matrix/client/v3{path}");
    let request = match method {
        "PUT" => server.put(&path).json(&body),
        "POST" => server.post(&path).json(&body),
        "DELETE" => server.delete(&path),
        _ => server.get(&path),
    };
    let answer = request.add_header(who.0.clone(), who.1.clone()).await;
    answer.assert_status_ok();
    answer.json()
}

async fn user(server: &TestServer, name: &str) -> Auth {
    let path = "/_matrix/client/v3/register";
    let asked: Value = server.post(path).json(&json!({ "username": name, "password": "pw" })).await.json();
    let auth = json!({ "type": "m.login.dummy", "session": asked["session"] });
    let done: Value =
        server.post(path).json(&json!({ "username": name, "password": "pw", "auth": auth })).await.json();
    bearer(&done["access_token"])
}

// Another device of a user.
async fn device(server: &TestServer, name: &str) -> Auth {
    let login = json!({
        "type": "m.login.password",
        "identifier": { "type": "m.id.user", "user": name },
        "password": "pw",
    });
    let done: Value = server.post("/_matrix/client/v3/login").json(&login).await.json();
    bearer(&done["access_token"])
}

async fn sync(server: &TestServer, who: &Auth, since: &Value, timeout: u64) -> Value {
    let path = format!("/sync?timeout={timeout}&since={}", since.as_str().expect("a token"));
    call(server, "GET", &path, who, Value::Null).await
}

struct Room {
    server: TestServer,
    ann: Auth,
    ann_phone: Auth,
    ben: Auth,
    id: String,
    other: String,
    event: String,
}

// Ann with two devices and Ben, in two rooms, one of them with a message.
async fn room() -> Room {
    let server = TestServer::builder().transport(Transport::HttpRandomPort).build(router(AppState::new()));
    let ann = user(&server, "ann").await;
    let ben = user(&server, "ben").await;
    let ann_phone = device(&server, "ann").await;
    let mut ids = Vec::new();
    for name in ["one", "two"] {
        let made = call(&server, "POST", "/createRoom", &ann, json!({ "name": name, "preset": "public_chat" })).await;
        let id = made["room_id"].as_str().unwrap().to_string();
        call(&server, "POST", &format!("/rooms/{id}/join"), &ben, json!({})).await;
        ids.push(id);
    }
    let (other, id) = (ids.pop().unwrap(), ids.pop().unwrap());
    let path = format!("/rooms/{id}/send/m.room.message/t1");
    let sent = call(&server, "PUT", &path, &ben, json!({ "msgtype": "m.text", "body": "hello" })).await;
    let event = sent["event_id"].as_str().unwrap().to_string();
    // Something to be told of in the other room, before anyone's token.
    call(&server, "PUT", &format!("/user/@ann:localhost/rooms/{other}/tags/m.favourite"), &ann, json!({})).await;
    Room { server, ann, ann_phone, ben, id, other, event }
}

async fn token(server: &TestServer, who: &Auth) -> Value {
    call(server, "GET", "/sync", who, Value::Null).await["next_batch"].clone()
}

fn of<'a>(answer: &'a Value, room: &str, block: &str, kind: &str) -> Option<&'a Value> {
    let events = answer["rooms"]["join"][room][block]["events"].as_array()?;
    events.iter().find(|e| e["type"] == kind).map(|e| &e["content"])
}

// The next answer after `since`, asked for before `act` and given because of it.
async fn told(r: &Room, who: &Auth, since: &Value, act: impl std::future::Future<Output = ()>) -> Value {
    let start = Instant::now();
    let (answer, ()) = tokio::join!(sync(&r.server, who, since, 20_000), async {
        tokio::time::sleep(Duration::from_millis(150)).await;
        act.await;
    });
    assert!(start.elapsed() < Duration::from_secs(10), "nobody woke the one who waited");
    assert_ne!(&answer["next_batch"], since, "news without a new token are thrown away by clients: {answer}");
    answer
}

#[tokio::test]
async fn a_chat_read_on_one_device_is_read_on_the_other() {
    let r = room().await;
    let since = token(&r.server, &r.ann_phone).await;
    let read = json!({ "m.fully_read": r.event, "m.read.private": r.event });
    let marks = format!("/rooms/{}/read_markers", r.id);
    let mut answer = told(&r, &r.ann_phone, &since, async {
        call(&r.server, "POST", &marks, &r.ann, read.clone()).await;
    })
    .await;
    // The marker and the receipt are two changes: they may come in two answers.
    let mut seen = (false, false);
    let mut since = since;
    for _ in 0..3 {
        seen.0 |= of(&answer, &r.id, "account_data", "m.fully_read") == Some(&json!({ "event_id": r.event }));
        seen.1 |= of(&answer, &r.id, "ephemeral", "m.receipt")
            .is_some_and(|c| c[&r.event]["m.read.private"]["@ann:localhost"].is_object());
        assert!(answer["rooms"]["join"][&r.other].is_null(), "nothing changed there: {answer}");
        since = answer["next_batch"].clone();
        if seen == (true, true) {
            break;
        }
        answer = sync(&r.server, &r.ann_phone, &since, 1000).await;
    }
    assert_eq!(seen, (true, true), "the marker, the receipt");
    // Told once.
    let after = sync(&r.server, &r.ann_phone, &since, 0).await;
    assert!(after["rooms"]["join"][&r.id].is_null(), "told again: {after}");
    // The same mark again is no news.
    call(&r.server, "POST", &marks, &r.ann, json!({ "m.fully_read": r.event })).await;
    let after = sync(&r.server, &r.ann_phone, &since, 0).await;
    assert!(after["rooms"]["join"][&r.id]["account_data"]["events"].as_array().is_none_or(Vec::is_empty), "{after}");
    // A private receipt and the marker are nobody else's.
    let ben = call(&r.server, "GET", "/sync", &r.ben, Value::Null).await;
    assert!(!ben.to_string().contains("m.read.private") && !ben.to_string().contains("m.fully_read"), "{ben}");
    // A device that signs in now, and one that asks.
    let new = call(&r.server, "GET", "/sync", &device(&r.server, "ann").await, Value::Null).await;
    assert_eq!(of(&new, &r.id, "account_data", "m.fully_read"), Some(&json!({ "event_id": r.event })));
    let path = format!("/user/@ann:localhost/rooms/{}/account_data/m.fully_read", r.id);
    assert_eq!(call(&r.server, "GET", &path, &r.ann, Value::Null).await, json!({ "event_id": r.event }));
}

#[tokio::test]
async fn a_public_receipt_is_news_to_the_room() {
    let r = room().await;
    let since = token(&r.server, &r.ben).await;
    let path = format!("/rooms/{}/receipt/m.read/{}", r.id, r.event);
    let answer = told(&r, &r.ben, &since, async {
        call(&r.server, "POST", &path, &r.ann, json!({})).await;
    })
    .await;
    let receipt = of(&answer, &r.id, "ephemeral", "m.receipt").expect("the receipt");
    assert!(receipt[&r.event]["m.read"]["@ann:localhost"].is_object(), "{receipt}");
    let after = sync(&r.server, &r.ben, &answer["next_batch"], 0).await;
    assert_eq!(of(&after, &r.id, "ephemeral", "m.receipt"), None, "told again");
}

#[tokio::test]
async fn typing_is_told_when_it_begins_and_when_it_is_over() {
    let r = room().await;
    let since = token(&r.server, &r.ben).await;
    let path = format!("/rooms/{}/typing/@ann:localhost", r.id);
    let began = told(&r, &r.ben, &since, async {
        call(&r.server, "PUT", &path, &r.ann, json!({ "typing": true, "timeout": 900 })).await;
    })
    .await;
    assert_eq!(of(&began, &r.id, "ephemeral", "m.typing"), Some(&json!({ "user_ids": ["@ann:localhost"] })));
    // She never says that she has stopped.
    let over = told(&r, &r.ben, &began["next_batch"], async {}).await;
    assert_eq!(of(&over, &r.id, "ephemeral", "m.typing"), Some(&json!({ "user_ids": [] })));
}

#[tokio::test]
async fn settings_and_tags_are_told_once_and_the_last_tag_goes() {
    let r = room().await;
    let since = token(&r.server, &r.ann_phone).await;
    let tag = format!("/user/@ann:localhost/rooms/{}/tags/m.favourite", r.other);
    let answer = told(&r, &r.ann_phone, &since, async {
        call(&r.server, "DELETE", &tag, &r.ann, Value::Null).await;
    })
    .await;
    assert_eq!(of(&answer, &r.other, "account_data", "m.tag"), Some(&json!({ "tags": {} })));
    assert_eq!(answer["account_data"]["events"], json!([]), "nothing of no room changed");
    let since = answer["next_batch"].clone();
    let answer = told(&r, &r.ann_phone, &since, async {
        call(&r.server, "PUT", "/user/@ann:localhost/account_data/im.example", &r.ann, json!({ "a": 1 })).await;
    })
    .await;
    assert_eq!(answer["account_data"]["events"], json!([{ "type": "im.example", "content": { "a": 1 } }]));
    assert_eq!(answer["rooms"]["join"], json!({}), "no room changed");
    // Another's settings are theirs alone.
    let ben = sync(&r.server, &r.ben, &since, 0).await;
    assert_eq!(ben["account_data"]["events"], json!([]));
}

#[tokio::test]
async fn who_joins_is_told_all_there_is_of_the_room() {
    let r = room().await;
    call(&r.server, "POST", &format!("/rooms/{}/receipt/m.read/{}", r.id, r.event), &r.ann, json!({})).await;
    let cat = user(&r.server, "cat").await;
    let since = token(&r.server, &cat).await;
    call(&r.server, "POST", &format!("/rooms/{}/join", r.id), &cat, json!({})).await;
    let answer = sync(&r.server, &cat, &since, 0).await;
    assert!(of(&answer, &r.id, "ephemeral", "m.receipt").is_some(), "{answer}");
}

#[tokio::test]
async fn sliding_sync_tells_the_same_once() {
    let r = room().await;
    let ask = |pos: Option<String>, timeout: u64| {
        let pos = pos.map(|p| format!("&pos={p}")).unwrap_or_default();
        let path = format!("/_matrix/client/unstable/org.matrix.simplified_msc3575/sync?timeout={timeout}{pos}");
        let request = r.server.post(&path).json(&json!({ "lists": {} }));
        let request = request.add_header(r.ann_phone.0.clone(), r.ann_phone.1.clone());
        async move {
            let answer = request.await;
            answer.assert_status_ok();
            answer.json::<Value>()
        }
    };
    let pos = |answer: &Value| Some(answer["pos"].as_str().unwrap().to_string());
    let first = ask(None, 0).await;
    let quiet = ask(pos(&first), 0).await;
    assert_eq!(quiet["extensions"]["account_data"], json!({ "global": [], "rooms": {} }));
    let read = json!({ "m.fully_read": r.event, "m.read": r.event });
    call(&r.server, "POST", &format!("/rooms/{}/read_markers", r.id), &r.ann, read).await;
    let news = ask(pos(&quiet), 5000).await;
    let extensions = &news["extensions"];
    assert_ne!(news["pos"], quiet["pos"]);
    assert_eq!(extensions["account_data"]["rooms"][&r.id]["events"][0]["type"], "m.fully_read", "{extensions}");
    assert!(extensions["receipts"]["rooms"][&r.id]["content"][&r.event]["m.read"].is_object(), "{extensions}");
    assert!(extensions["account_data"]["rooms"][&r.other].is_null(), "{extensions}");
    let after = ask(pos(&news), 0).await;
    assert_eq!(after["extensions"]["receipts"]["rooms"], json!({}));
    assert_eq!(after["extensions"]["account_data"]["rooms"], json!({}));
}
