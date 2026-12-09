use std::path::PathBuf;
use std::sync::Arc;

use serde::Deserialize;
use tokenizers::{PaddingParams, PaddingStrategy, PostProcessor, Tokenizer, TruncationParams};
use tract_onnx::prelude::*;

use super::{EmbedError, Embedder, EmbeddingSpec};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ModelConfig {
    model_path: PathBuf,
    tokenizer_path: PathBuf,
    sequence_length: usize,
    /// `"mean"`: the graph outputs per-token embeddings `[1, sequence_length,
    /// dims]` (a plain Hugging Face export) and Kosha averages them over the
    /// attention mask. Unset: the graph outputs one pooled `[1, dims]`.
    #[serde(default)]
    pooling: Option<Pooling>,
    /// Scale each vector to unit length (what sentence-transformers does for
    /// cosine models).
    #[serde(default)]
    normalize: bool,
    /// Explicit padding token override (e.g. `"<pad>"` or `"[PAD]"`).
    /// When unset, Kosha uses the tokenizer's declared padding settings,
    /// falling back to `"<pad>"`, then `"[PAD]"`.
    #[serde(default)]
    pad_token: Option<String>,
}

#[derive(Deserialize, Clone, Copy, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Pooling {
    Mean,
}

enum Input {
    Ids,
    AttentionMask,
    TypeIds,
}

pub(super) struct OnnxEmbedder {
    model: String,
    dims: usize,
    sequence_length: usize,
    tokenizer: Tokenizer,
    inputs: Vec<Input>,
    pooling: Option<Pooling>,
    normalize: bool,
    plan: Arc<TypedRunnableModel>,
}

impl OnnxEmbedder {
    pub(super) fn load(spec: &EmbeddingSpec, config: &ModelConfig) -> Result<Self, EmbedError> {
        let not_configured = |reason: &dyn std::fmt::Display| {
            EmbedError::NotConfigured(format!("ONNX embedding model {}: {reason}", spec.model))
        };
        let sequence_length = config.sequence_length;
        if !(1..=512).contains(&sequence_length) {
            return Err(not_configured(&"sequence_length must be in 1..=512"));
        }
        let mut tokenizer =
            Tokenizer::from_file(&config.tokenizer_path).map_err(|e| not_configured(&e))?;
        if tokenizer
            .get_post_processor()
            .is_some_and(|p| p.added_tokens(false) >= sequence_length)
        {
            return Err(not_configured(&"sequence_length leaves no room for text"));
        }
        let truncation = TruncationParams {
            max_length: sequence_length,
            direction: tokenizer
                .get_truncation()
                .map(|params| params.direction)
                .unwrap_or_default(),
            ..TruncationParams::default()
        };
        tokenizer
            .with_truncation(Some(truncation))
            .map_err(|e| not_configured(&e))?;
        let padding = resolve_padding(
            &tokenizer,
            config.pad_token.as_deref(),
            sequence_length,
            &not_configured,
        )?;
        tokenizer.with_padding(Some(padding));

        let mut model = tract_onnx::onnx()
            .model_for_path(&config.model_path)
            .map_err(|e| not_configured(&e))?;
        let inputs = model
            .input_outlets()
            .map_err(|e| not_configured(&e))?
            .iter()
            .map(|outlet| match model.node(outlet.node).name.as_str() {
                "input_ids" => Ok(Input::Ids),
                "attention_mask" => Ok(Input::AttentionMask),
                "token_type_ids" => Ok(Input::TypeIds),
                name => Err(not_configured(&format_args!("unsupported input {name:?}"))),
            })
            .collect::<Result<Vec<_>, _>>()?;
        if !inputs.iter().any(|i| matches!(i, Input::Ids))
            || !inputs.iter().any(|i| matches!(i, Input::AttentionMask))
        {
            return Err(not_configured(
                &"model needs input_ids and attention_mask inputs",
            ));
        }
        for i in 0..inputs.len() {
            model
                .set_input_fact(
                    i,
                    InferenceFact::dt_shape(i64::datum_type(), tvec!(1, sequence_length)),
                )
                .map_err(|e| not_configured(&e))?;
        }
        let dims = spec.dims as usize;
        let model = model.into_optimized().map_err(|e| not_configured(&e))?;
        let outputs = model.output_outlets().map_err(|e| not_configured(&e))?;
        let shape: &[usize] = match config.pooling {
            None => &[1, dims],
            Some(Pooling::Mean) => &[1, sequence_length, dims],
        };
        if outputs.is_empty()
            || (config.pooling.is_none() && outputs.len() != 1)
            || !model.output_fact(0).is_ok_and(|fact| {
                fact.datum_type == f32::datum_type() && fact.shape.as_concrete() == Some(shape)
            })
        {
            return Err(not_configured(&format_args!(
                "model's first output must be a float32 tensor of shape {shape:?}"
            )));
        }
        Ok(Self {
            model: spec.model.clone(),
            dims,
            sequence_length,
            tokenizer,
            inputs,
            pooling: config.pooling,
            normalize: config.normalize,
            plan: model.into_runnable().map_err(|e| not_configured(&e))?,
        })
    }

    fn embed_one(&self, text: &str) -> Result<Vec<f32>, EmbedError> {
        let failed = |stage| {
            EmbedError::Provider(format!(
                "ONNX embedding model {}: {stage} failed",
                self.model
            ))
        };
        let encoding = self
            .tokenizer
            .encode(text, true)
            .map_err(|_| failed("tokenization"))?;
        let mut inputs = TVec::with_capacity(self.inputs.len());
        for input in &self.inputs {
            let values = match input {
                Input::Ids => encoding.get_ids(),
                Input::AttentionMask => encoding.get_attention_mask(),
                Input::TypeIds => encoding.get_type_ids(),
            };
            let values: Vec<_> = values.iter().copied().map(i64::from).collect();
            let tensor = Tensor::from_shape(&[1, self.sequence_length], &values)
                .map_err(|_| failed("input preparation"))?;
            inputs.push(tensor.into_tvalue());
        }
        let outputs = self.plan.run(inputs).map_err(|_| failed("inference"))?;
        let vector = outputs[0]
            .to_plain_array_view::<f32>()
            .map_err(|_| failed("output decoding"))?;
        let mut vector: Vec<f32> = match self.pooling {
            None => vector.iter().copied().collect(),
            Some(Pooling::Mean) => mean_pool(
                vector.as_slice().ok_or_else(|| failed("output decoding"))?,
                encoding.get_attention_mask(),
                self.dims,
            ),
        };
        if self.normalize {
            normalize(&mut vector);
        }
        Ok(vector)
    }
}

impl Embedder for OnnxEmbedder {
    fn model_id(&self) -> &str {
        &self.model
    }

    fn dims(&self) -> usize {
        self.dims
    }

    fn embed(&self, texts: &[&str]) -> Result<Vec<Vec<f32>>, EmbedError> {
        texts.iter().map(|text| self.embed_one(text)).collect()
    }
}

fn resolve_padding(
    tokenizer: &Tokenizer,
    configured_pad_token: Option<&str>,
    sequence_length: usize,
    not_configured: &dyn Fn(&dyn std::fmt::Display) -> EmbedError,
) -> Result<PaddingParams, EmbedError> {
    let mut padding = match configured_pad_token {
        Some(token) => {
            if token.is_empty() {
                return Err(not_configured(&"pad_token must not be empty"));
            }
            let pad_id = tokenizer.token_to_id(token).ok_or_else(|| {
                not_configured(&format_args!(
                    "configured pad_token {token:?} is not in tokenizer vocabulary"
                ))
            })?;
            let mut params = tokenizer.get_padding().cloned().unwrap_or_default();
            params.pad_id = pad_id;
            params.pad_token = token.to_string();
            params
        }
        None => match tokenizer.get_padding() {
            Some(params) => params.clone(),
            None => {
                let (pad_token, pad_id) = ["<pad>", "[PAD]"]
                    .into_iter()
                    .find_map(|tok| tokenizer.token_to_id(tok).map(|id| (tok, id)))
                    .ok_or_else(|| {
                        not_configured(
                            &"tokenizer must declare padding, have a <pad> or [PAD] token, or set pad_token",
                        )
                    })?;
                PaddingParams {
                    pad_id,
                    pad_token: pad_token.to_string(),
                    ..PaddingParams::default()
                }
            }
        },
    };
    padding.strategy = PaddingStrategy::Fixed(sequence_length);
    padding.pad_to_multiple_of = None;
    Ok(padding)
}

/// The average of the token vectors in `tokens` (row-major `[seq, dims]`)
/// whose attention-mask entry is set.
fn mean_pool(tokens: &[f32], mask: &[u32], dims: usize) -> Vec<f32> {
    let mut sum = vec![0f32; dims];
    let mut n = 0f32;
    for (row, _) in tokens
        .chunks_exact(dims)
        .zip(mask)
        .filter(|(_, m)| **m != 0)
    {
        for (s, v) in sum.iter_mut().zip(row) {
            *s += v;
        }
        n += 1.0;
    }
    if n > 0.0 {
        sum.iter_mut().for_each(|s| *s /= n);
    }
    sum
}

fn normalize(v: &mut [f32]) {
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    if norm > 0.0 {
        v.iter_mut().for_each(|x| *x /= norm);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn xlmr_tokenizer() -> Tokenizer {
        // Minimal XLM-RoBERTa-style Unigram + Metaspace + TemplateProcessing
        // tokenizer with `<pad>` at non-zero id 1 and no `padding` block,
        // including Latin, Sinhala, and Tamil pieces.
        let json = serde_json::json!({
            "version": "1.0",
            "truncation": null,
            "padding": null,
            "added_tokens": [
                {"id": 0, "content": "<s>", "single_word": false, "lstrip": false, "rstrip": false, "normalized": false, "special": true},
                {"id": 1, "content": "<pad>", "single_word": false, "lstrip": false, "rstrip": false, "normalized": false, "special": true},
                {"id": 2, "content": "</s>", "single_word": false, "lstrip": false, "rstrip": false, "normalized": false, "special": true},
                {"id": 3, "content": "<unk>", "single_word": false, "lstrip": false, "rstrip": false, "normalized": false, "special": true}
            ],
            "normalizer": {"type": "NFKC"},
            "pre_tokenizer": {"type": "Metaspace", "replacement": "▁", "prepend_scheme": "always"},
            "post_processor": {
                "type": "TemplateProcessing",
                "single": [
                    {"SpecialToken": {"id": "<s>", "type_id": 0}},
                    {"Sequence": {"id": "A", "type_id": 0}},
                    {"SpecialToken": {"id": "</s>", "type_id": 0}}
                ],
                "pair": [
                    {"SpecialToken": {"id": "<s>", "type_id": 0}},
                    {"Sequence": {"id": "A", "type_id": 0}},
                    {"SpecialToken": {"id": "</s>", "type_id": 0}},
                    {"SpecialToken": {"id": "</s>", "type_id": 0}},
                    {"Sequence": {"id": "B", "type_id": 0}},
                    {"SpecialToken": {"id": "</s>", "type_id": 0}}
                ],
                "special_tokens": {
                    "<s>": {"id": "<s>", "ids": [0], "tokens": ["<s>"]},
                    "</s>": {"id": "</s>", "ids": [2], "tokens": ["</s>"]}
                }
            },
            "decoder": {"type": "Metaspace", "replacement": "▁", "prepend_scheme": "always"},
            "model": {
                "type": "Unigram",
                "unk_id": 3,
                "vocab": [
                    ["<s>", 0.0],
                    ["<pad>", 0.0],
                    ["</s>", 0.0],
                    ["<unk>", 0.0],
                    ["▁kottu", -1.0],
                    ["▁කොත්තු", -1.0],
                    ["▁கொத்து", -1.0]
                ]
            }
        });
        Tokenizer::from_bytes(json.to_string().as_bytes()).unwrap()
    }

    fn not_configured(reason: &dyn std::fmt::Display) -> EmbedError {
        EmbedError::NotConfigured(reason.to_string())
    }

    #[test]
    fn mean_pool_skips_padding_and_normalize_scales_to_unit_length() {
        let tokens = [1.0, 2.0, 3.0, 4.0, 100.0, 100.0];
        let mut v = mean_pool(&tokens, &[1, 1, 0], 2);
        assert_eq!(v, vec![2.0, 3.0]);
        normalize(&mut v);
        assert!((v.iter().map(|x| x * x).sum::<f32>() - 1.0).abs() < 1e-6);
        assert_eq!(mean_pool(&tokens, &[0, 0, 0], 2), vec![0.0, 0.0]);
    }

    #[test]
    fn resolve_padding_falls_back_to_xlmr_pad_token_and_pads_multilingual_text() {
        let mut tok = xlmr_tokenizer();
        assert!(tok.get_padding().is_none());
        let padding = resolve_padding(&tok, None, 6, &not_configured).unwrap();
        assert_eq!(padding.pad_id, 1);
        assert_eq!(padding.pad_token, "<pad>");
        assert!(matches!(padding.strategy, PaddingStrategy::Fixed(6)));

        tok.with_padding(Some(padding));
        for (text, expected_id) in [("kottu", 4u32), ("කොත්තු", 5), ("கொத்து", 6)]
        {
            let enc = tok.encode(text, true).unwrap();
            assert_eq!(enc.get_ids(), &[0, expected_id, 2, 1, 1, 1], "{text}");
            assert_eq!(enc.get_attention_mask(), &[1, 1, 1, 0, 0, 0], "{text}");
        }
    }

    #[test]
    fn resolve_padding_supports_explicit_pad_token_override_and_rejects_invalid() {
        let json = serde_json::json!({
            "version": "1.0",
            "padding": {
                "strategy": "BatchLongest",
                "direction": "Right",
                "pad_to_multiple_of": null,
                "pad_id": 0,
                "pad_type_id": 0,
                "pad_token": "[PAD]"
            },
            "pre_tokenizer": {"type": "Whitespace"},
            "model": {
                "type": "WordLevel",
                "unk_token": "<unk>",
                "vocab": {"[PAD]": 0, "<custom_pad>": 1, "hello": 2, "<unk>": 3}
            }
        });
        let tok = Tokenizer::from_bytes(json.to_string().as_bytes()).unwrap();

        // Unset keeps the tokenizer's declared padding.
        let declared = resolve_padding(&tok, None, 4, &not_configured).unwrap();
        assert_eq!(declared.pad_id, 0);
        assert_eq!(declared.pad_token, "[PAD]");

        // Explicit pad_token overrides the declared padding.
        let overridden = resolve_padding(&tok, Some("<custom_pad>"), 4, &not_configured).unwrap();
        assert_eq!(overridden.pad_id, 1);
        assert_eq!(overridden.pad_token, "<custom_pad>");

        // Missing or empty explicit pad_token fails with NotConfigured.
        assert!(matches!(
            resolve_padding(&tok, Some("<missing>"), 4, &not_configured),
            Err(EmbedError::NotConfigured(msg)) if msg.contains("<missing>")
        ));
        assert!(matches!(
            resolve_padding(&tok, Some(""), 4, &not_configured),
            Err(EmbedError::NotConfigured(msg)) if msg.contains("empty")
        ));
    }

    #[test]
    fn resolve_padding_errors_when_no_padding_or_known_pad_token_exists() {
        let json = serde_json::json!({
            "version": "1.0",
            "pre_tokenizer": {"type": "Whitespace"},
            "model": {
                "type": "WordLevel",
                "unk_token": "<unk>",
                "vocab": {"<custom>": 0, "hello": 1, "<unk>": 2}
            }
        });
        let tok = Tokenizer::from_bytes(json.to_string().as_bytes()).unwrap();
        assert!(matches!(
            resolve_padding(&tok, None, 4, &not_configured),
            Err(EmbedError::NotConfigured(msg)) if msg.contains("<pad>") && msg.contains("[PAD]")
        ));
        // Explicit pad_token recovers it.
        let custom = resolve_padding(&tok, Some("<custom>"), 4, &not_configured).unwrap();
        assert_eq!(custom.pad_id, 0);
        assert_eq!(custom.pad_token, "<custom>");
    }
}
