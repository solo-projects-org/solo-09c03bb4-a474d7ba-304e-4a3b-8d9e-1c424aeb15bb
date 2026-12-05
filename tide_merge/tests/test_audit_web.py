"""回单算法核对的 Flask 端到端测试。"""

import io
import os
import sys

import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from app.audit import sha256_file  # noqa: E402
from app.merge import parse_side_params, run_pipeline  # noqa: E402
from app.web import create_app  # noqa: E402

HEADER = b"station,utc_second,diff\n"


@pytest.fixture()
def app(tmp_path):
    os.environ["TIDE_DATA_DIR"] = str(tmp_path / "data")
    app = create_app()
    app.config["TESTING"] = True
    yield app


@pytest.fixture()
def client(app):
    return app.test_client()


def _make_reference(tmp_path):
    old = tmp_path / "old.csv"
    new = tmp_path / "new.csv"
    old.write_text(
        "station,utc_second,code\n"
        "A,1000,32767\nA,1001,-9000\nA,1002,100\nA,1003,10\nA,1004,5\n"
        "A,1006,1\nB,1000,-9000\nB,1001,20\n",
        encoding="utf-8",
    )
    new.write_text(
        "station,utc_second,code\n"
        "A,1000,-32766\nA,1001,7\nA,1003,-9999\nA,1004,5\nA,1005,9\n"
        "A,1006,-1\nB,1000,30\n",
        encoding="utf-8",
    )
    ref = tmp_path / "ref.parquet"
    meta = tmp_path / "ref.meta.json"
    run_pipeline(
        str(old), str(new),
        parse_side_params("-9000", "1", "0", "旧档"),
        parse_side_params("-9999", "1", "0", "新档"),
        str(ref), str(meta),
    )
    return ref


def test_audit_sample_full_flow(client):
    # 生成样例对照档
    rv = client.post("/build-audit-sample")
    assert rv.status_code == 302
    page = client.get("/").get_data(as_text=True)
    assert "核对样例对照档已生成" in page
    assert len([c for c in page if c in "0123456789abcdef"]) > 0

    # 下载样例回单
    rv = client.get("/download-audit-receipt")
    assert rv.status_code == 200
    receipt_bytes = rv.data
    assert receipt_bytes.startswith(b"station,utc_second,diff")

    # 页面展示样例摘要
    page = client.get("/").get_data(as_text=True)
    assert "样例对照档内容 SHA-256" in page


def test_audit_with_sample_reference_and_receipt(client, tmp_path):
    client.post("/build-audit-sample")
    ref = _make_reference(tmp_path)  # 仅用于取一份等价摘要逻辑,核对仍走样例档
    rv = client.get("/download-audit-receipt")
    data = {
        "ref_source": "audit_sample",
        "digest": "",
        "receipt_file": (io.BytesIO(rv.data), "receipt.csv"),
    }
    rv = client.post("/audit", data=data, content_type="multipart/form-data")
    assert rv.status_code == 200
    page = rv.get_data(as_text=True)
    assert "核对结果" in page
    assert "跳过缺失 + 精确相减" in page
    # 样例回单正是 skip_exact 口径
    assert "能重现整份回单的口径（1 种）" in page
    assert "能重现整份回单的口径（0 种）" not in page
    assert "未换档" in page
    # 被排除的三个口径均有第一处差异与两侧原值
    assert "错算" in page or "多算" in page or "漏算" in page
    assert "报缺" in page or "未报" in page


def test_audit_digest_mismatch_prompts_rerun(client, tmp_path):
    ref = _make_reference(tmp_path)
    receipt = HEADER + b"A,1000,-65533\nA,1004,0\nA,1006,-2\n"
    data = {
        "ref_source": "upload",
        "digest": "0" * 64,
        "ref_file": (open(ref, "rb"), "ref.parquet"),
        "receipt_file": (io.BytesIO(receipt), "receipt.csv"),
    }
    rv = client.post("/audit", data=data, content_type="multipart/form-data")
    assert rv.status_code == 302
    page = client.get("/").get_data(as_text=True)
    assert "摘要不符" in page and "按现档重跑回单" in page


def test_audit_correct_digest_proceeds(client, tmp_path):
    ref = _make_reference(tmp_path)
    digest = sha256_file(str(ref))
    receipt = HEADER + b"A,1000,-65533\nA,1004,0\nA,1006,-2\n"
    with open(ref, "rb") as fh:
        data = {
            "ref_source": "upload",
            "digest": digest,
            "ref_file": (fh, "ref.parquet"),
            "receipt_file": (io.BytesIO(receipt), "receipt.csv"),
        }
        rv = client.post("/audit", data=data, content_type="multipart/form-data")
    assert rv.status_code == 200
    page = rv.get_data(as_text=True)
    assert "核对结果" in page and digest in page


def test_audit_bad_reference_no_diagnostic(client, tmp_path):
    receipt = HEADER + b"A,1000,1\n"
    data = {
        "ref_source": "upload",
        "digest": "",
        "ref_file": (io.BytesIO(b"garbage"), "ref.parquet"),
        "receipt_file": (io.BytesIO(receipt), "receipt.csv"),
    }
    rv = client.post("/audit", data=data, content_type="multipart/form-data")
    assert rv.status_code == 302
    page = client.get("/").get_data(as_text=True)
    assert "读档或解析失败,未出诊断" in page
    assert "garbage" not in page


def test_audit_bad_receipt_no_diagnostic(client, tmp_path):
    ref = _make_reference(tmp_path)
    bad_receipt = b"station,time,diff\nA,1,2\n"
    with open(ref, "rb") as fh:
        data = {
            "ref_source": "upload",
            "digest": "",
            "ref_file": (fh, "ref.parquet"),
            "receipt_file": (io.BytesIO(bad_receipt), "receipt.csv"),
        }
        rv = client.post("/audit", data=data, content_type="multipart/form-data")
    page = client.get("/").get_data(as_text=True)
    assert "读档或解析失败,未出诊断" in page


def test_audit_missing_receipt_file(client, tmp_path):
    ref = _make_reference(tmp_path)
    with open(ref, "rb") as fh:
        data = {
            "ref_source": "upload", "digest": "",
            "ref_file": (fh, "ref.parquet"),
        }
        rv = client.post("/audit", data=data, content_type="multipart/form-data")
    assert rv.status_code == 302
    assert "缺少回单" in client.get("/").get_data(as_text=True)


def test_audit_marks_stale_when_reference_swapped(client, tmp_path, monkeypatch):
    """核对期间换档:结果页标注「按旧档」。"""
    import shutil
    import threading
    import app.web as web_module

    ref = _make_reference(tmp_path)
    digest = sha256_file(str(ref))
    # 另一份内容不同但结构合法的对照档,用于中途替换
    other = tmp_path / "other.parquet"
    other_meta = tmp_path / "other.meta.json"
    other_old = tmp_path / "other_old.csv"
    other_new = tmp_path / "other_new.csv"
    other_old.write_text(
        "station,utc_second,code\nA,1000,1\nA,1001,2\n", encoding="utf-8")
    other_new.write_text(
        "station,utc_second,code\nA,1000,3\nA,1001,4\n", encoding="utf-8")
    run_pipeline(
        str(other_old), str(other_new),
        parse_side_params("-9000", "1", "0", "旧档"),
        parse_side_params("-9999", "1", "0", "新档"),
        str(other), str(other_meta),
    )
    receipt = HEADER + b"A,1000,-65533\nA,1004,0\nA,1006,-2\n"
    fired = threading.Event()

    def swapping_run_audit(reference_path, receipt_path):
        # 模拟核对途中对照档被整体替换(同路径、不同内容、不同指纹)
        shutil.copyfile(other, reference_path)
        fired.set()
        return {
            "receipt_rows": 3, "matched": [],
            "excluded": [{
                "policy_id": "skip_exact", "name": "n", "description": "d",
                "expected_rows": 0,
                "issue": {"kind": "错算", "station": "A", "utc_second": 1000,
                          "old_raw": "x", "new_raw": "y",
                          "expected": 1, "actual": 2},
            }],
        }

    monkeypatch.setattr(web_module, "run_audit", swapping_run_audit)
    with open(ref, "rb") as fh:
        data = {
            "ref_source": "upload", "digest": digest,
            "ref_file": (fh, "ref.parquet"),
            "receipt_file": (io.BytesIO(receipt), "receipt.csv"),
        }
        rv = client.post("/audit", data=data, content_type="multipart/form-data")
    assert fired.is_set()
    assert rv.status_code == 200
    page = rv.get_data(as_text=True)
    assert "换档" in page and "旧档" in page


def test_audit_sample_source_not_built(client):
    data = {
        "ref_source": "audit_sample", "digest": "",
        "receipt_file": (io.BytesIO(HEADER + b"A,1,1\n"), "r.csv"),
    }
    rv = client.post("/audit", data=data, content_type="multipart/form-data")
    assert rv.status_code == 302
    assert "样例对照档尚未生成" in client.get("/").get_data(as_text=True)
