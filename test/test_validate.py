import numpy as np, pandas as pd
from validate_data import validate

F = ["a", "b"]
def df(n=2000, **kw):
    d = pd.DataFrame({"a": np.ones(n), "b": np.ones(n), "is_attack": [0] * n}); 
    for k, v in kw.items(): d[k] = v
    return d

def test_ok():            assert validate(df(), F)[0]
def test_trop_court():    assert not validate(df(10), F)[0]
def test_colonne_absente(): assert not validate(df().drop(columns="a"), F)[0]
def test_infini():        assert not validate(df(a=np.inf), F)[0]
def test_nulls():         assert not validate(df(b=np.nan), F)[0]
