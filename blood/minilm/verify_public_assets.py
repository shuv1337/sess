"""Optional reference test: stock public tokenizer asset + independent ONNX runtime."""
import json, os, pathlib, subprocess, sys
os.environ["TOKENIZERS_PARALLELISM"]="false"
import numpy as np
from tokenizers import Tokenizer
from onnxruntime import InferenceSession
exe, asset, ffi = (pathlib.Path(v).resolve() for v in sys.argv[1:])
files = [asset/"vocab.txt", asset/"model.onnx",
         asset/"onnxruntime-osx-arm64-1.20.1/lib/libonnxruntime.1.20.1.dylib", ffi]
t=Tokenizer.from_file(str(asset/"tokenizer.json"))
t.enable_truncation(max_length=256)
ort=InferenceSession(str(files[1]),providers=["CPUExecutionProvider"])
cases=[
    "Hello world!", "  HELLO\u0000, \t world\n!", "Café naïve FIANCÉ résumé",
    "你好，世界。 東京 한글", "Müller – rock’n’roll [MASK] [CLS]",
    "Linux: /foo_bar/baz.go; 🦆 status=200", "x "*750,
    "qwerty" * 45, "a"*999+"山", "[PAD] [UNK] [SEP]", "",
]
def clipped(s):
    return s.encode()[:1000].decode(errors="ignore")
errors=[]
for text in cases:
    enc = t.encode(clipped(text))
    got = json.loads(subprocess.check_output([exe,*files,"-"],input=text.encode()))
    assert got["ids"]==enc.ids,(text[:80],got["ids"][:30],enc.ids[:30])
    inp = dict(input_ids=[enc.ids],attention_mask=[enc.attention_mask],token_type_ids=[enc.type_ids])
    seq=ort.run(["last_hidden_state"],{k:np.asarray(v,dtype=np.int64) for k,v in inp.items()})[0][0]
    mask=np.asarray(enc.attention_mask)[:,None]
    mean=(seq*mask).sum(axis=0)/mask.sum()
    expected=mean/np.linalg.norm(mean)
    result=np.array(got["embedding"])
    assert result.shape==(384,) and np.all(np.isfinite(result))
    error=float(np.max(np.abs(expected-result)));errors.append(error)
    assert error<2e-5 and abs(np.linalg.norm(result)-1)<1e-9,(text,error)
print(json.dumps({"cases":len(cases),"exact_tokenizer_ids":True,
    "max_abs_embedding_difference":max(errors),"all_384_finite_unit_vectors":True}))
