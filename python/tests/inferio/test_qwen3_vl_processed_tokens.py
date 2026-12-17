from inferio.impl.qwen3_vl import Qwen3VLEmbeddingModel
from inferio.inferio_types import PredictionInput


class FakeEmbedder:
    max_length = 10
    text_padding = 2

    def format_model_input(self, text=None):
        return [{"role": "user", "content": [{"type": "text", "text": text}]}]

    class processor:
        @staticmethod
        def apply_chat_template(convs, add_generation_prompt, tokenize):
            return ["<s>" + c[0]["content"][0]["text"] for c in convs]

        @staticmethod
        def tokenizer(prompt, truncation, max_length, padding, pad_to_multiple_of):
            ids = list(prompt[:max_length] if truncation else prompt)
            if padding:
                ids += [0] * (-len(ids) % pad_to_multiple_of)
            return {"input_ids": ids}


def test_processed_tokens_counts_text_only_inputs_after_template_and_truncation():
    model = Qwen3VLEmbeddingModel("unused")
    inputs = [
        PredictionInput(data={"text": "ab"}, file=None),
        PredictionInput(data={"text": "a" * 50}, file=None),
        PredictionInput(data={"text": "ab"}, file=b"img"),
        PredictionInput(data={"text": "ab", "image": "x"}, file=None),
        PredictionInput(data="plain", file=None),
    ]
    assert model.processed_tokens(inputs) == [None] * 5, "unloaded: no reading"
    model.embedder = FakeEmbedder()
    assert model.processed_tokens(inputs) == [6, 10, None, None, None]
