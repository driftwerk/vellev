//! A client set to base64 (see [`Options::vector_format`](crate::Options))
//! sends its vectors as strings and asks for them back as strings. The
//! request types keep `vector: Option<Vec<f32>>`, so it is the JSON the
//! client has built that is changed, at the places the API takes a vector
//! and nowhere else: a property of an object may be called `vector` and
//! hold numbers, and is its owner's.

use serde_json::Value;

/// `body` with every vector it carries as base64, and `"vector_format":
/// "base64"` where it asks for objects back with theirs. Whether it
/// changed anything is the second part: only then does the node need to
/// be one that knows base64.
pub(crate) fn shaped(mut body: Value) -> (Value, bool) {
    let mut changed = false;
    if let Value::Object(request) = &mut body {
        changed |= as_string(request);
        // A batch: the changes that take a vector, which only the upserts,
        // inserts and patches do.
        if let Some(Value::Array(changes)) = request.get_mut("changes") {
            for change in changes {
                if let Value::Object(change) = change {
                    changed |= as_string(change);
                }
            }
        }
        // What asks for objects back with their vectors: nearest, keyword,
        // hybrid and the list. A caller that chose a format keeps it.
        if request.get("vectors") == Some(&Value::Bool(true))
            && !request.contains_key("vector_format")
        {
            request.insert("vector_format".into(), Value::from("base64"));
            changed = true;
        }
        // One that asked for base64 itself needs a node that knows it just
        // the same.
        changed |= request.get("vector_format") == Some(&Value::from("base64"));
    }
    (body, changed)
}

/// `vector` of `member`, if it is an array of numbers, as base64. An empty
/// one, and one with anything else in it, are left for the node to refuse
/// as it would have.
fn as_string(member: &mut serde_json::Map<String, Value>) -> bool {
    let Some(Value::Array(numbers)) = member.get("vector") else {
        return false;
    };
    let vector: Option<Vec<f32>> = numbers
        .iter()
        .map(|number| number.as_f64().map(|number| number as f32))
        .collect();
    match vector {
        Some(vector) if !vector.is_empty() => {
            member.insert(
                "vector".into(),
                Value::from(vellev_api::wire::encode(&vector)),
            );
            true
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use vellev_api::wire::encode;
    use vellev_api::{Change, Changes, Content, Hybrid, Keyword, Nearest, Page};
    use vellev_core::{CollectionName, ObjectId};

    fn id() -> ObjectId {
        ObjectId(Default::default())
    }

    fn notes() -> CollectionName {
        CollectionName::new("notes").unwrap()
    }

    fn vector() -> Vec<f32> {
        vec![0.5, -0.0, f32::from_bits(1), 1e15]
    }

    fn of(body: impl serde::Serialize) -> Value {
        serde_json::to_value(body).unwrap()
    }

    #[test]
    fn a_vector_of_an_object_a_patch_a_search_and_a_hybrid_search_goes_as_a_string() {
        let sent = encode(&vector());
        for body in [
            of(Content::new(Default::default()).vector(vector())),
            of(Changes::new(Default::default()).vector(vector())),
            of(Nearest::to_vector(vector(), 5)),
            of(Hybrid::new("fox", 5).vector(vector())),
        ] {
            let (shaped, changed) = shaped(body.clone());
            assert!(changed, "{body}");
            assert_eq!(shaped["vector"], json!(sent), "{body}");
            let mut as_it_was = shaped.clone();
            as_it_was["vector"] = body["vector"].clone();
            assert_eq!(as_it_was, body, "nothing else is touched");
        }
    }

    #[test]
    fn every_change_of_a_batch_that_takes_a_vector_goes_as_a_string() {
        let sent = encode(&vector());
        let body = of(vellev_api::Batch::new(vec![
            Change::upsert(
                notes(),
                id(),
                Content::new(Default::default()).vector(vector()),
            ),
            Change::Insert {
                collection: notes(),
                id: id(),
                properties: Default::default(),
                vector: Some(vector()),
            },
            Change::patch(
                notes(),
                id(),
                Changes::new(Default::default()).vector(vector()),
            ),
            Change::upsert(notes(), id(), Content::new(Default::default())),
            Change::delete(notes(), id()),
        ]));
        let (shaped, changed) = shaped(body);
        assert!(changed);
        let changes = shaped["changes"].as_array().unwrap();
        for change in &changes[..3] {
            assert_eq!(change["vector"], json!(sent), "{change}");
        }
        for change in &changes[3..] {
            assert!(change.get("vector").is_none(), "{change}");
        }
    }

    #[test]
    fn a_property_called_vector_is_the_objects_own_and_is_left_as_it_is() {
        let mut properties = serde_json::Map::new();
        properties.insert("vector".into(), json!([1, 2, 3]));
        let content = Content::new(properties).vector(vector());
        let (alone, _) = shaped(of(&content));
        assert_eq!(alone["properties"]["vector"], json!([1, 2, 3]));
        let batch = of(vellev_api::Batch::new(vec![Change::upsert(
            notes(),
            id(),
            content,
        )]));
        let (in_batch, _) = shaped(batch);
        assert_eq!(
            in_batch["changes"][0]["properties"]["vector"],
            json!([1, 2, 3])
        );
        assert!(in_batch["changes"][0]["vector"].is_string());
    }

    #[test]
    fn a_request_that_asks_for_vectors_asks_for_them_as_base64_and_one_that_does_not_does_not() {
        for body in [
            of(Nearest::to_vector(vec![1.0], 5).vectors(true)),
            of(Nearest::to_text("fox", 5).vectors(true)),
            of(Keyword::new("fox", 5).vectors(true)),
            of(Hybrid::new("fox", 5).vectors(true)),
            of(Page::new(5).vectors(true)),
        ] {
            let (shaped, changed) = shaped(body.clone());
            assert!(changed, "{body}");
            assert_eq!(shaped["vector_format"], json!("base64"), "{body}");
        }
        for body in [
            of(Keyword::new("fox", 5)),
            of(Page::new(5)),
            of(Nearest::to_text("fox", 5).vectors(false)),
        ] {
            let (shaped, changed) = shaped(body.clone());
            assert!(!changed, "{body}");
            assert_eq!(shaped, body);
        }
    }

    #[test]
    fn a_format_the_caller_chose_is_not_overridden_and_a_body_with_nothing_to_change_is_not_a_change(
    ) {
        let chosen = of(Page::new(5)
            .vectors(true)
            .vector_format(vellev_api::VectorFormat::Json));
        let (shaped, changed) = shaped(chosen.clone());
        assert_eq!((shaped, changed), (chosen, false));
        for body in [
            json!({ "limit": 5 }),
            json!(null),
            json!([1, 2]),
            json!({ "vector": null }),
        ] {
            assert_eq!(shaped_of(&body), (body.clone(), false), "{body}");
        }
    }

    #[test]
    fn a_caller_who_asked_for_base64_itself_needs_a_node_that_knows_it_as_much_as_one_the_client_asked_for(
    ) {
        let own = of(Nearest::to_text("fox", 5)
            .vectors(true)
            .vector_format(vellev_api::VectorFormat::Base64));
        let (shaped, changed) = shaped(own.clone());
        assert_eq!((shaped, changed), (own, true));
    }

    #[test]
    fn a_number_that_json_cannot_hold_is_left_for_the_node_to_refuse_as_it_would_have() {
        let body = of(Content::new(Default::default()).vector(vec![1.0, f32::NAN]));
        assert_eq!(body["vector"], json!([1.0, null]));
        assert_eq!(shaped(body.clone()), (body, false));
        let empty = of(Content::new(Default::default()).vector(vec![]));
        assert_eq!(shaped(empty.clone()), (empty, false));
    }

    fn shaped_of(body: &Value) -> (Value, bool) {
        shaped(body.clone())
    }
}
