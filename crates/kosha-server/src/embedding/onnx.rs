use std::borrow::Cow;
use std::path::PathBuf;
use std::sync::Arc;

use serde::Deserialize;
use tokenizers::{PaddingParams, PaddingStrategy, PostProcessor, Tokenizer, TruncationParams};
use tract_onnx::prelude::*;
use tract_onnx::tract_hir::infer::Factoid;

use super::{EmbedError, EmbedRole, Embedder, EmbeddingSpec};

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
    /// Optional prefix prepended to search queries (`knn.query_text`) before
    /// tokenization, e.g. `"query: "` for E5 models.
    #[serde(default)]
    query_prefix: Option<String>,
    /// Optional prefix prepended to document text at ingest before
    /// tokenization, e.g. `"passage: "` for E5 models.
    #[serde(default)]
    document_prefix: Option<String>,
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
    dynamic_seq: bool,
    pad_id: u32,
    pad_type_id: u32,
    tokenizer: Tokenizer,
    inputs: Vec<Input>,
    pooling: Option<Pooling>,
    normalize: bool,
    query_prefix: Option<String>,
    document_prefix: Option<String>,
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
        let pad_id = padding.pad_id;
        let pad_type_id = padding.pad_type_id;

        let model = tract_onnx::onnx()
            .model_for_path(&config.model_path)
            .map_err(|e| not_configured(&e))?;
        let inputs = parse_inputs(&model, &not_configured)?;
        let dims = spec.dims as usize;
        let (plan, dynamic_seq) = build_runnable_plan(
            model,
            &config.model_path,
            inputs.len(),
            sequence_length,
            config.pooling,
            dims,
            &not_configured,
        )?;
        if dynamic_seq {
            tokenizer.with_padding(None);
        } else {
            tokenizer.with_padding(Some(padding));
        }

        Ok(Self {
            model: spec.model.clone(),
            dims,
            sequence_length,
            dynamic_seq,
            pad_id,
            pad_type_id,
            tokenizer,
            inputs,
            pooling: config.pooling,
            normalize: config.normalize,
            query_prefix: config.query_prefix.clone().filter(|p| !p.is_empty()),
            document_prefix: config.document_prefix.clone().filter(|p| !p.is_empty()),
            plan,
        })
    }

    fn embed_one(&self, text: &str, prefix: Option<&str>) -> Result<Vec<f32>, EmbedError> {
        let failed = |stage| {
            EmbedError::Provider(format!(
                "ONNX embedding model {}: {stage} failed",
                self.model
            ))
        };
        let input_text: Cow<'_, str> = match prefix {
            Some(p) if !p.is_empty() => Cow::Owned(format!("{p}{text}")),
            _ => Cow::Borrowed(text),
        };
        let encoding = self
            .tokenizer
            .encode(input_text.as_ref(), true)
            .map_err(|_| failed("tokenization"))?;
        let empty_dynamic = self.dynamic_seq && encoding.get_ids().is_empty();
        let seq = if empty_dynamic {
            1
        } else if self.dynamic_seq {
            encoding.get_ids().len()
        } else {
            self.sequence_length
        };
        let empty_ids = [self.pad_id];
        let empty_mask = [0u32];
        let empty_type_ids = [self.pad_type_id];
        let mut inputs = TVec::with_capacity(self.inputs.len());
        for input in &self.inputs {
            let values: &[u32] = if empty_dynamic {
                match input {
                    Input::Ids => &empty_ids,
                    Input::AttentionMask => &empty_mask,
                    Input::TypeIds => &empty_type_ids,
                }
            } else {
                match input {
                    Input::Ids => encoding.get_ids(),
                    Input::AttentionMask => encoding.get_attention_mask(),
                    Input::TypeIds => encoding.get_type_ids(),
                }
            };
            let values: Vec<_> = values.iter().copied().map(i64::from).collect();
            let tensor =
                Tensor::from_shape(&[1, seq], &values).map_err(|_| failed("input preparation"))?;
            inputs.push(tensor.into_tvalue());
        }
        let outputs = self.plan.run(inputs).map_err(|_| failed("inference"))?;
        let vector = outputs[0]
            .to_plain_array_view::<f32>()
            .map_err(|_| failed("output decoding"))?;
        let mask: &[u32] = if empty_dynamic {
            &empty_mask
        } else {
            encoding.get_attention_mask()
        };
        let mut vector: Vec<f32> = match self.pooling {
            None => vector.iter().copied().collect(),
            Some(Pooling::Mean) => mean_pool(
                vector.as_slice().ok_or_else(|| failed("output decoding"))?,
                mask,
                self.dims,
            ),
        };
        if self.normalize {
            normalize(&mut vector);
        }
        Ok(vector)
    }

    fn embed_with_prefix(
        &self,
        texts: &[&str],
        prefix: Option<&str>,
    ) -> Result<Vec<Vec<f32>>, EmbedError> {
        texts
            .iter()
            .map(|text| self.embed_one(text, prefix))
            .collect()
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
        self.embed_with_prefix(texts, None)
    }

    fn embed_for_role(&self, texts: &[&str], role: EmbedRole) -> Result<Vec<Vec<f32>>, EmbedError> {
        let prefix = match role {
            EmbedRole::Document => self.document_prefix.as_deref(),
            EmbedRole::Query => self.query_prefix.as_deref(),
        };
        self.embed_with_prefix(texts, prefix)
    }
}

fn parse_inputs(
    model: &InferenceModel,
    not_configured: &dyn Fn(&dyn std::fmt::Display) -> EmbedError,
) -> Result<Vec<Input>, EmbedError> {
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
    Ok(inputs)
}

/// True when every input tensor in `model` leaves its sequence axis (dim 1)
/// symbolic/unknown rather than fixed to a concrete length.
fn inputs_have_dynamic_seq(model: &InferenceModel, input_count: usize) -> bool {
    (0..input_count).all(|i| {
        model.input_fact(i).ok().is_some_and(|fact| {
            fact.shape
                .dims()
                .nth(1)
                .and_then(|d| d.concretize())
                .and_then(|td| td.to_i64().ok())
                .is_none()
        })
    })
}

fn output_fact_matches(
    model: &TypedModel,
    pooling: Option<Pooling>,
    seq_dim: TDim,
    dims: usize,
) -> bool {
    let Ok(outputs) = model.output_outlets() else {
        return false;
    };
    if outputs.is_empty() || (pooling.is_none() && outputs.len() != 1) {
        return false;
    }
    let Ok(fact) = model.output_fact(0) else {
        return false;
    };
    if fact.datum_type != f32::datum_type() {
        return false;
    }
    match pooling {
        None => fact.shape.as_concrete() == Some(&[1, dims]),
        Some(Pooling::Mean) => {
            fact.shape.rank() == 3
                && fact.shape[0] == 1.into()
                && fact.shape[1] == seq_dim
                && fact.shape[2] == dims.into()
        }
    }
}

/// Compile `model` into a runnable plan. When the graph leaves its sequence
/// axis symbolic, compile with symbolic `[1, S]` so short queries do not pay
/// full `sequence_length` padding cost; fall back to fixed `[1, sequence_length]`
/// if the graph declares a concrete sequence length or cannot optimize symbolically.
fn build_runnable_plan(
    mut model: InferenceModel,
    model_path: &std::path::Path,
    input_count: usize,
    sequence_length: usize,
    pooling: Option<Pooling>,
    dims: usize,
    not_configured: &dyn Fn(&dyn std::fmt::Display) -> EmbedError,
) -> Result<(Arc<TypedRunnableModel>, bool), EmbedError> {
    if inputs_have_dynamic_seq(&model, input_count) {
        let sym_s = model.symbols.sym("S");
        let seq_dim = sym_s.to_dim();
        let dynamic_ok = (0..input_count)
            .try_for_each(|i| {
                model.set_input_fact(
                    i,
                    InferenceFact::dt_shape(i64::datum_type(), tvec!(1.into(), seq_dim.clone())),
                )
            })
            .and_then(|()| model.into_optimized())
            .ok()
            .filter(|opt| output_fact_matches(opt, pooling, seq_dim, dims))
            .and_then(|opt| opt.into_runnable().ok());
        if let Some(plan) = dynamic_ok {
            return Ok((plan, true));
        }
        // Re-load cleanly for static-shape compilation if symbolic optimization
        // failed on a custom graph.
        model = tract_onnx::onnx()
            .model_for_path(model_path)
            .map_err(|e| not_configured(&e))?;
    }

    for i in 0..input_count {
        model
            .set_input_fact(
                i,
                InferenceFact::dt_shape(i64::datum_type(), tvec!(1, sequence_length)),
            )
            .map_err(|e| not_configured(&e))?;
    }
    let model = model.into_optimized().map_err(|e| not_configured(&e))?;
    let expected_shape: &[usize] = match pooling {
        None => &[1, dims],
        Some(Pooling::Mean) => &[1, sequence_length, dims],
    };
    if !output_fact_matches(&model, pooling, sequence_length.into(), dims) {
        return Err(not_configured(&format_args!(
            "model's first output must be a float32 tensor of shape {expected_shape:?}"
        )));
    }
    let plan = model.into_runnable().map_err(|e| not_configured(&e))?;
    Ok((plan, false))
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

    #[test]
    fn dynamic_seq_and_query_document_prefixes_work_end_to_end() {
        use base64::Engine;

        // Dynamic `[1, seq]` opset-13 graph: Mul(input_ids, attention_mask) ->
        // Gather(weights[6, 2]) -> `[1, seq, 2]` token vectors for mean pooling.
        // weights: 0:<pad>=[0,0], 1:red=[1,0], 2:blue=[0,1],
        //          3:query:=[3,0], 4:passage:=[0,3], 5:same=[1,1].
        let graph = base64::engine::general_purpose::STANDARD
            .decode(concat!(
                "CAg6rAIKLAoJaW5wdXRfaWRzCg5hdHRlbnRpb25fbWFzaxIKbWFza2VkX2lkcyIDTXVsCi8KB3dlaWdodHMKCm1hc2",
                "tlZF9pZHMSEHRva2VuX2VtYmVkZGluZ3MiBkdhdGhlchIYZHluYW1pY190b2tlbl9lbWJlZGRpbmdzKkEIBggCEAFC",
                "B3dlaWdodHNKMAAAAAAAAAAAAACAPwAAAAAAAAAAAACAPwAAQEAAAAAAAAAAAAAAQEAAAIA/AACAP1oeCglpbnB1dF",
                "9pZHMSEQoPCAcSCwoCCAEKBRIDc2VxWiMKDmF0dGVudGlvbl9tYXNrEhEKDwgHEgsKAggBCgUSA3NlcWIpChB0b2tl",
                "bl9lbWJlZGRpbmdzEhUKEwgBEg8KAggBCgUSA3NlcQoCCAJCAhAN",
            ))
            .unwrap();
        let dir = std::env::temp_dir().join(format!("kosha-test-onnx-dyn-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let model_path = dir.join("model.onnx");
        let tokenizer_path = dir.join("tokenizer.json");
        std::fs::write(&model_path, graph).unwrap();
        std::fs::write(
            &tokenizer_path,
            serde_json::json!({
                "version": "1.0",
                "truncation": null,
                "padding": null,
                "pre_tokenizer": {"type": "WhitespaceSplit"},
                "model": {
                    "type": "WordLevel",
                    "unk_token": "<pad>",
                    "vocab": {
                        "<pad>": 0, "red": 1, "blue": 2,
                        "query:": 3, "passage:": 4, "same": 5
                    }
                }
            })
            .to_string(),
        )
        .unwrap();

        let spec = EmbeddingSpec {
            model: "dyn-e5@1".into(),
            dims: 2,
            distance_metric: Some("cosine".into()),
            provider: Some("onnx".into()),
        };
        let cfg = ModelConfig {
            model_path,
            tokenizer_path,
            sequence_length: 4,
            pooling: Some(Pooling::Mean),
            normalize: true,
            pad_token: None,
            query_prefix: Some("query: ".into()),
            document_prefix: Some("passage: ".into()),
        };
        let embedder = OnnxEmbedder::load(&spec, &cfg).unwrap();
        assert!(
            embedder.dynamic_seq,
            "symbolic sequence axis should use dynamic plan"
        );

        // Query prefix shifts "same" ([1,1]) toward x via "query:" ([3,0]) -> mean [2, 0.5].
        let q = embedder
            .embed_for_role(&["same"], EmbedRole::Query)
            .unwrap();
        assert!(
            q[0][0] > q[0][1] * 3.5,
            "query prefix not applied: {:?}",
            q[0]
        );

        // Document prefix shifts "same" ([1,1]) toward y via "passage:" ([0,3]) -> mean [0.5, 2].
        let d = embedder
            .embed_for_role(&["same"], EmbedRole::Document)
            .unwrap();
        assert!(
            d[0][1] > d[0][0] * 3.5,
            "document prefix not applied: {:?}",
            d[0]
        );

        // Unprefixed embed keeps "same" symmetric [1/sqrt(2), 1/sqrt(2)].
        let raw = embedder.embed(&["same"]).unwrap();
        assert!((raw[0][0] - raw[0][1]).abs() < 1e-5, "{:?}", raw[0]);

        // Empty input under dynamic mode with no prefix does not fail and returns zeros.
        let empty = embedder.embed(&[""]).unwrap();
        assert_eq!(empty[0], vec![0.0, 0.0]);

        // Inputs longer than sequence_length truncate cleanly.
        let long = embedder.embed(&["red red red red blue blue"]).unwrap();
        assert!(
            (long[0][0] - 1.0).abs() < 1e-5 && long[0][1].abs() < 1e-5,
            "{:?}",
            long[0]
        );

        std::fs::remove_dir_all(dir).unwrap();
    }
}
