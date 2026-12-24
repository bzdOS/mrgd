// START_AI_HEADER
// MODULE: crates/runtime/src/hub_sync/channel.rs
// PURPOSE: The encrypted channel of one hub exchange, on any carrier: an
//          ephemeral X25519 key each side, the node proving itself with its
//          ed25519 key, then AEAD records with a counter in each direction.
// INTENT: No protocol of our own: Noise NN (snow) makes the keys, and the node
//         authenticates by channel binding (Noise spec 11.2), signing the
//         handshake hash. The hash covers both ephemeral keys, so a swapped one
//         gives the two ends different hashes and the signature does not verify.
//         The device checks the signature against the key in its invite before
//         it sends anything.
// DEPENDENCIES: snow, mrgd_core::substrate::node_auth, ed25519_dalek
// PUBLIC_API: Hello, accept, Channel::{seal, open, binding}, verify (crate only)
// END_AI_HEADER

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use mrgd_core::substrate::node_auth::NodeSigner;

const PARAMS: &str = "Noise_NN_25519_ChaChaPoly_SHA256";
const PROOF: &[u8] = b"mrgd-hub-channel-v1";
// Noise limits one message to 65535 bytes, 16 of them the authentication tag.
pub(crate) const RECORD: usize = 65535;
const PLAIN: usize = RECORD - 16;

fn failed(what: snow::Error) -> String {
    format!("hub peer: channel: {what}")
}

fn builder() -> Result<snow::Builder<'static>, String> {
    Ok(snow::Builder::new(PARAMS.parse().map_err(failed)?))
}

// verify:start
//   purpose: Check a detached ed25519 signature, key and signature as given on
//            the wire.
//   input:  public key (base64url), bytes, signature
//   output: whether it verifies
//   sideEffects: none
// verify:end
pub(crate) fn verify(pubkey: &str, bytes: &[u8], sig: &[u8]) -> bool {
    let check = || -> Option<()> {
        let key: [u8; 32] = URL_SAFE_NO_PAD.decode(pubkey).ok()?.try_into().ok()?;
        let sig: [u8; 64] = sig.try_into().ok()?;
        VerifyingKey::from_bytes(&key)
            .ok()?
            .verify(bytes, &Signature::from_bytes(&sig))
            .ok()
    };
    check().is_some()
}

fn proof_bytes(hash: &[u8]) -> Vec<u8> {
    [PROOF, hash].concat()
}

/// One established channel. Records must be opened in the order sealed.
pub(crate) struct Channel {
    noise: snow::TransportState,
    binding: String,
}

impl Channel {
    /// The handshake hash: the same at both ends, different for every channel.
    pub(crate) fn binding(&self) -> &str {
        &self.binding
    }

    fn finish(noise: snow::HandshakeState) -> Result<Self, String> {
        let binding = URL_SAFE_NO_PAD.encode(noise.get_handshake_hash());
        Ok(Self {
            noise: noise.into_transport_mode().map_err(failed)?,
            binding,
        })
    }

    // seal:start
    //   purpose: Encrypt one part as records, each under the next counter value.
    //   input:  plaintext
    //   output: records back to back, all but the last of full length
    //   sideEffects: advances the sending counter
    // seal:end
    pub(crate) fn seal(&mut self, plain: &[u8]) -> Result<Vec<u8>, String> {
        let mut out = Vec::with_capacity(plain.len() + 16 * (plain.len() / PLAIN + 1));
        let mut record = vec![0u8; RECORD];
        for chunk in plain.chunks(PLAIN) {
            let n = self
                .noise
                .write_message(chunk, &mut record)
                .map_err(failed)?;
            out.extend_from_slice(&record[..n]);
        }
        Ok(out)
    }

    // open:start
    //   purpose: Decrypt what seal made at the other end.
    //   input:  records
    //   output: plaintext, or an error for anything altered, repeated or reordered
    //   sideEffects: advances the receiving counter
    // open:end
    pub(crate) fn open(&mut self, wire: &[u8]) -> Result<Vec<u8>, String> {
        let mut out = Vec::with_capacity(wire.len());
        let mut record = vec![0u8; RECORD];
        for chunk in wire.chunks(RECORD) {
            let n = self
                .noise
                .read_message(chunk, &mut record)
                .map_err(failed)?;
            out.extend_from_slice(&record[..n]);
        }
        Ok(out)
    }
}

/// The device's side of a handshake under way.
pub(crate) struct Hello(snow::HandshakeState);

impl Hello {
    // new:start
    //   purpose: Start a handshake with a fresh ephemeral key.
    //   input:  none
    //   output: (state, the message for the node)
    //   sideEffects: none
    // new:end
    pub(crate) fn new() -> Result<(Self, Vec<u8>), String> {
        let mut noise = builder()?.build_initiator().map_err(failed)?;
        let mut message = vec![0u8; RECORD];
        let n = noise.write_message(&[], &mut message).map_err(failed)?;
        message.truncate(n);
        Ok((Self(noise), message))
    }

    // finish:start
    //   purpose: Take the node's answer and check that the node of the invite
    //            holds the other end.
    //   input:  the node's handshake message and sealed proof, the node's public
    //           key from the invite
    //   output: the channel
    //   sideEffects: none
    // finish:end
    pub(crate) fn finish(
        mut self,
        message: &[u8],
        proof: &[u8],
        node_pub: &str,
    ) -> Result<Channel, String> {
        let mut payload = vec![0u8; RECORD];
        self.0.read_message(message, &mut payload).map_err(failed)?;
        let hash = self.0.get_handshake_hash().to_vec();
        let mut channel = Channel::finish(self.0)?;
        let signature = channel.open(proof)?;
        if !verify(node_pub, &proof_bytes(&hash), &signature) {
            return Err("hub peer: the other end is not the invited node".to_string());
        }
        Ok(channel)
    }
}

// accept:start
//   purpose: The node's side: answer a handshake with a fresh ephemeral key and
//            the node's signature over the handshake hash.
//   input:  the device's message, the node's key
//   output: (channel, handshake message, sealed proof)
//   sideEffects: none
// accept:end
pub(crate) fn accept(
    message: &[u8],
    signer: &NodeSigner,
) -> Result<(Channel, Vec<u8>, Vec<u8>), String> {
    let mut noise = builder()?.build_responder().map_err(failed)?;
    let mut payload = vec![0u8; RECORD];
    noise.read_message(message, &mut payload).map_err(failed)?;
    let mut answer = vec![0u8; RECORD];
    let n = noise.write_message(&[], &mut answer).map_err(failed)?;
    answer.truncate(n);
    let hash = noise.get_handshake_hash().to_vec();
    let mut channel = Channel::finish(noise)?;
    let proof = channel.seal(&signer.sign(&proof_bytes(&hash)))?;
    Ok((channel, answer, proof))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(name: &str) -> (NodeSigner, String, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("hub-channel-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let signer = NodeSigner::load_or_generate(&dir, name.to_string()).unwrap();
        let public = URL_SAFE_NO_PAD.encode(signer.verifying_key_bytes());
        (signer, public, dir)
    }

    #[test]
    fn records_carry_a_counter_and_refuse_replay_and_change() {
        let (signer, public, dir) = node("counter");
        let (hello, first) = Hello::new().unwrap();
        let (mut theirs, answer, proof) = accept(&first, &signer).unwrap();
        let mut ours = hello.finish(&answer, &proof, &public).unwrap();
        assert_eq!(ours.binding(), theirs.binding());
        let long: Vec<u8> = (0..200_000u32).map(|i| i as u8).collect();
        let sealed = ours.seal(&long).unwrap();
        assert_eq!(theirs.open(&sealed).unwrap(), long);
        assert!(theirs.open(&sealed).is_err(), "a repeated part");
        let mut altered = theirs.seal(b"part").unwrap();
        altered[0] ^= 1;
        assert!(ours.open(&altered).is_err(), "an altered part");
        let _ = std::fs::remove_dir_all(dir);
    }

    fn relay_leg(message: &[u8]) -> (Channel, Vec<u8>) {
        let mut noise = builder().unwrap().build_responder().unwrap();
        let mut payload = vec![0u8; RECORD];
        noise.read_message(message, &mut payload).unwrap();
        let mut answer = vec![0u8; RECORD];
        let n = noise.write_message(&[], &mut answer).unwrap();
        answer.truncate(n);
        (Channel::finish(noise).unwrap(), answer)
    }

    // A relay that ends the device's leg with its own ephemeral key and carries
    // the node's signature over from its own leg, and one that only alters the
    // node's key on the way.
    #[test]
    fn a_swapped_ephemeral_key_is_refused() {
        let (signer, public, dir) = node("real");
        let (hello, first) = Hello::new().unwrap();
        let (to_node, relay_first) = Hello::new().unwrap();
        let (_, node_answer, node_proof) = accept(&relay_first, &signer).unwrap();
        let from_node = to_node.finish(&node_answer, &node_proof, &public).unwrap();
        // The relay holds the keys of both legs, so it can reseal what the node
        // signed: the hash of the node's leg, not of the device's.
        let hash = URL_SAFE_NO_PAD.decode(from_node.binding()).unwrap();
        let carried = signer.sign(&proof_bytes(&hash));
        let (mut leg, answer) = relay_leg(&first);
        let proof = leg.seal(&carried).unwrap();
        let refused = hello.finish(&answer, &proof, &public).err().unwrap();
        assert!(refused.contains("not the invited node"), "{refused}");

        let (hello, first) = Hello::new().unwrap();
        let (_, mut answer, proof) = accept(&first, &signer).unwrap();
        answer[0] ^= 1;
        assert!(hello.finish(&answer, &proof, &public).is_err());
        let _ = std::fs::remove_dir_all(dir);
    }
}
