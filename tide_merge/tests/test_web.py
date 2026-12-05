"""Flask 端到端测试(含样例流程、错误处理、上次文件可下载)。"""

import io
import os
import sys

import pyarrow.parquet as pq
import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from app.web import create_app  # noqa: E402


@pytest.fixture()
def app(tmp_path):
    os.environ["TIDE_DATA_DIR"] = str(tmp_path / "data")
    app = create_app()
    app.config["TESTING"] = True
    yield app


@pytest.fixture()
def client(app):
    return app.test_client()


def form_files(old_bytes, new_bytes, **overrides):
    data = {
        "old_missing": "-9000", "old_scale": "0.5", "old_zero": "1000",
        "new_missing": "-9999", "new_scale": "0.25", "new_zero": "100",
    }
    data.update(overrides)
    data["old_file"] = (io.BytesIO(old_bytes), "old.csv")
    data["new_file"] = (io.BytesIO(new_bytes), "new.csv")
    return data


HEADER = b"station,utc_second,code\n"


def test_index_renders(client):
    rv = client.get("/")
    assert rv.status_code == 200
    assert "水位合档" in rv.get_data(as_text=True)


def test_upload_merge_and_download(client, app):
    old = HEADER + b"A,1000,100\nA,1001,-9000\nB,1000,40\n"
    new = HEADER + b"A,1000,20\nA,1002,80\nB,1000,-9999\n"
    rv = client.post("/merge", data=form_files(old, new),
                     content_type="multipart/form-data")
    assert rv.status_code == 302
    rv = client.get("/")
    page = rv.get_data(as_text=True)
    assert "合档成功" in page and "int16" in page

    rv = client.get("/download")
    assert rv.status_code == 200
    assert rv.headers["Content-Disposition"].startswith("attachment")
    table = pq.read_table(io.BytesIO(rv.data))
    assert table.num_rows == 4
    assert str(table.schema.field("new_level").type) == "int16"


def test_failed_merge_keeps_last_file(client):
    old = HEADER + b"A,1000,100\n"
    new = HEADER + b"A,1000,20\n"
    client.post("/merge", data=form_files(old, new),
                content_type="multipart/form-data")
    rv = client.get("/download")
    assert rv.status_code == 200
    good = rv.data

    # 非整毫米 -> 失败
    bad_old = HEADER + b"A,1000,3\n"
    rv = client.post("/merge", data=form_files(bad_old, new, old_scale="0.1"),
                     content_type="multipart/form-data")
    assert rv.status_code == 302
    page = client.get("/").get_data(as_text=True)
    assert "合档失败" in page and "仍可下载" in page

    rv = client.get("/download")
    assert rv.status_code == 200 and rv.data == good


def test_missing_param_errors(client):
    old = HEADER + b"A,1000,100\n"
    new = HEADER + b"A,1000,20\n"
    data = form_files(old, new)
    del data["old_scale"]
    rv = client.post("/merge", data=data, content_type="multipart/form-data")
    page = client.get("/").get_data(as_text=True)
    assert "不能为空" in page


def test_sample_flow(client):
    rv = client.post("/merge-sample")
    assert rv.status_code == 302
    page = client.get("/").get_data(as_text=True)
    assert "样例合档成功" in page

    rv = client.get("/download-sample")
    assert rv.status_code == 200
    table = pq.read_table(io.BytesIO(rv.data))
    rows = table.to_pylist()
    assert table.num_rows == 6
    # 抽查:旧档 100*0.5+1000=1050;新档报缺 -> int16 次小码 -32767
    assert rows[0]["old_level"] == 1050
    missing_row = next(r for r in rows if r["station"] == "B"
                       and r["utc_second"] == 1000)
    assert missing_row["new_level"] == -32767
    assert missing_row["old_level"] == 1020  # 40*0.5+1000


def test_download_without_file_404(client):
    assert client.get("/download").status_code == 404
    assert client.get("/download-sample").status_code == 404


def test_request_too_large_flashes(app, client):
    app.config["MAX_CONTENT_LENGTH"] = 100  # 100 字节,强制触发 413
    old = HEADER + b"A,1000,100\n" * 20
    new = HEADER + b"A,1000,20\n"
    rv = client.post("/merge", data=form_files(old, new),
                     content_type="multipart/form-data")
    assert rv.status_code == 302
    page = client.get("/").get_data(as_text=True)
    assert "超过" in page
