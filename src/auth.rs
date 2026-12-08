use anyhow::{Result, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha512};

#[derive(Deserialize)]
pub struct Credentials {
    pub access_key: String,
    pub secret_key: String,
}

pub fn jwt(credentials: &Credentials, params: &[(&str, &str)], nonce: &str) -> Result<String> {
    // All generated values are URI-unreserved. The only array key is states[].
    ensure!(
        params.iter().all(|(_, v)| v
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-._~".contains(&c))),
        "unsupported Upbit request parameter"
    );
    let mut payload = json!({"access_key":credentials.access_key,"nonce":nonce});
    if !params.is_empty() {
        let plain = params
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");
        payload["query_hash"] = hex::encode(Sha512::digest(plain.as_bytes())).into();
        payload["query_hash_alg"] = "SHA512".into();
    }
    let head = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS512","typ":"JWT"}"#);
    let body = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload)?);
    let message = format!("{head}.{body}");
    let mut mac = Hmac::<Sha512>::new_from_slice(credentials.secret_key.as_bytes())?;
    mac.update(message.as_bytes());
    Ok(format!(
        "{message}.{}",
        URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn signature_matches_an_independent_hs512_vector() -> Result<()> {
        let keys = Credentials {
            access_key: "public".into(),
            secret_key: "secret".into(),
        };
        let token = jwt(
            &keys,
            &[("states[]", "wait"), ("states[]", "watch")],
            "test-nonce",
        )?;
        assert_eq!(
            token.split('.').next_back(),
            Some(
                "IjXIGMQFatVrt7uGP8_28XzspHzaKYWTB0s0n3oHxdYj-EHeLqRIxy3aWPybcx81JB06pm7UEGCgcq1DVlrYGQ"
            )
        );
        Ok(())
    }
}
