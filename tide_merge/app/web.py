"""Flask 网页:上传新旧两份读数码 CSV,流式合档并下载 Parquet。

内存策略:
* 上传经 Werkzeug 自动落盘到 SpooledTemporaryFile(超过阈值即写磁盘),
  保存为临时文件,全程不把整档读入内存;
* 合档按 PyArrow 块流式读取、分批写 Parquet;
* 下载由 send_file 以分块方式发送。
任何一步失败都不会替换上次成功的完整文件。
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import tempfile
import threading

from flask import (
    Flask,
    abort,
    flash,
    redirect,
    render_template,
    request,
    send_file,
    url_for,
)

from .audit import (
    AuditError,
    DigestMismatchError,
    is_swapped,
    run_audit,
    sha256_file,
    stat_snapshot,
    verify_digest,
)
from .merge import MergeError, parse_side_params, run_pipeline

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SAMPLE_DIR = os.path.join(BASE_DIR, "..", "samples")
# 样例参数(与 samples/ 下 CSV 配套)
SAMPLE_PARAMS = {
    "old": {"missing": "-9000", "scale": "0.5", "zero": "1000"},
    "new": {"missing": "-9999", "scale": "0.25", "zero": "100"},
}
# 算法核对样例参数(与 samples/audit_*.csv 配套,比例均为 1、零点为 0)
AUDIT_SAMPLE_PARAMS = {
    "old": {"missing": "-9000", "scale": "1", "zero": "0"},
    "new": {"missing": "-9999", "scale": "1", "zero": "0"},
}
MAX_CONTENT_MB = int(os.environ.get("TIDE_MAX_CONTENT_MB", "512"))

logger = logging.getLogger(__name__)
merge_lock = threading.Lock()


def create_app() -> Flask:
    app = Flask(__name__)
    app.config["SECRET_KEY"] = os.environ.get("TIDE_SECRET_KEY", "dev-only-secret")
    app.config["MAX_CONTENT_LENGTH"] = MAX_CONTENT_MB * 1024 * 1024

    # 在应用工厂内解析,便于测试通过环境变量隔离数据目录
    data_dir = os.environ.get(
        "TIDE_DATA_DIR", os.path.join(BASE_DIR, "..", "data")
    )
    os.makedirs(data_dir, exist_ok=True)
    output_parquet = os.path.join(data_dir, "water_levels.parquet")
    output_meta = os.path.join(data_dir, "water_levels.meta.json")
    sample_parquet = os.path.join(data_dir, "sample.parquet")
    sample_meta = os.path.join(data_dir, "sample.meta.json")
    audit_sample_parquet = os.path.join(data_dir, "audit_sample.parquet")
    audit_sample_meta = os.path.join(data_dir, "audit_sample.meta.json")

    # -- 辅助 ----------------------------------------------------------------

    def load_meta(path: str) -> dict | None:
        if not os.path.exists(path):
            return None
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except (OSError, json.JSONDecodeError):
            return None

    def safe_digest(path: str) -> str | None:
        """供页面展示的内容 SHA-256;读失败不报错、不影响页面。"""
        if not os.path.exists(path):
            return None
        try:
            return sha256_file(path)
        except AuditError:
            return None

    def save_upload(field: str, workdir: str) -> str:
        f = request.files.get(field)
        if f is None or f.filename == "":
            raise MergeError(f"缺少上传文件:{field}")
        dst = os.path.join(workdir, f"{field}.csv")
        # stream 在小文件时是内存 SpooledTemporaryFile、大文件时是磁盘文件;
        # copyfileobj 分块复制,不整档入内存
        with open(dst, "wb") as out:
            shutil.copyfileobj(f.stream, out, length=1024 * 1024)
        return dst

    def merge_workdir() -> str:
        return tempfile.mkdtemp(prefix="tide-upload-")

    # -- 页面 ----------------------------------------------------------------

    @app.get("/")
    def index():
        return render_template(
            "index.html",
            max_mb=MAX_CONTENT_MB,
            sample_params=SAMPLE_PARAMS,
            audit_sample_params=AUDIT_SAMPLE_PARAMS,
            meta=load_meta(output_meta),
            sample_meta=load_meta(sample_meta),
            audit_meta=load_meta(audit_sample_meta),
            ref_digest=safe_digest(output_parquet),
            audit_digest=safe_digest(audit_sample_parquet),
            report=None,
        )

    # -- 上传合档 ------------------------------------------------------------

    @app.post("/merge")
    def merge_upload():
        workdir = merge_workdir()
        try:
            form = request.form
            old_params = parse_side_params(
                form.get("old_missing", ""), form.get("old_scale", ""),
                form.get("old_zero", ""), "旧档",
            )
            new_params = parse_side_params(
                form.get("new_missing", ""), form.get("new_scale", ""),
                form.get("new_zero", ""), "新档",
            )
            old_path = save_upload("old_file", workdir)
            new_path = save_upload("new_file", workdir)
            with merge_lock:  # 串行合档,避免并发互相覆盖结果
                meta = run_pipeline(
                    old_path, new_path, old_params, new_params,
                    output_parquet, output_meta,
                    sources={"mode": "upload"},
                )
            flash(
                f"合档成功:{meta['rows']} 行,水位列类型 {meta['level_type']},"
                f"保留码 未报={meta['sentinels']['unreported']} / "
                f"报缺={meta['sentinels']['missing']}。",
                "ok",
            )
        except MergeError as e:
            flash(f"合档失败:{e}。上次成功的文件仍可下载。", "error")
        finally:
            shutil.rmtree(workdir, ignore_errors=True)
        return redirect(url_for("index"))

    # -- 样例合档 ------------------------------------------------------------

    @app.post("/merge-sample")
    def merge_sample():
        old_csv = os.path.join(SAMPLE_DIR, "old_readings.csv")
        new_csv = os.path.join(SAMPLE_DIR, "new_readings.csv")
        if not (os.path.exists(old_csv) and os.path.exists(new_csv)):
            flash("样例文件缺失。", "error")
            return redirect(url_for("index"))
        try:
            old_params = parse_side_params(
                SAMPLE_PARAMS["old"]["missing"],
                SAMPLE_PARAMS["old"]["scale"],
                SAMPLE_PARAMS["old"]["zero"], "旧档",
            )
            new_params = parse_side_params(
                SAMPLE_PARAMS["new"]["missing"],
                SAMPLE_PARAMS["new"]["scale"],
                SAMPLE_PARAMS["new"]["zero"], "新档",
            )
            with merge_lock:
                meta = run_pipeline(
                    old_csv, new_csv, old_params, new_params,
                    sample_parquet, sample_meta,
                    sources={"mode": "sample"},
                )
            flash(
                f"样例合档成功:{meta['rows']} 行,水位列类型 "
                f"{meta['level_type']}。", "ok",
            )
        except MergeError as e:
            flash(f"样例合档失败:{e}。", "error")
        return redirect(url_for("index"))

    # -- 算法核对样例对照档 ---------------------------------------------------

    @app.post("/build-audit-sample")
    def build_audit_sample():
        old_csv = os.path.join(SAMPLE_DIR, "audit_old.csv")
        new_csv = os.path.join(SAMPLE_DIR, "audit_new.csv")
        if not (os.path.exists(old_csv) and os.path.exists(new_csv)):
            flash("核对样例文件缺失。", "error")
            return redirect(url_for("index"))
        try:
            old_params = parse_side_params(
                AUDIT_SAMPLE_PARAMS["old"]["missing"],
                AUDIT_SAMPLE_PARAMS["old"]["scale"],
                AUDIT_SAMPLE_PARAMS["old"]["zero"], "旧档",
            )
            new_params = parse_side_params(
                AUDIT_SAMPLE_PARAMS["new"]["missing"],
                AUDIT_SAMPLE_PARAMS["new"]["scale"],
                AUDIT_SAMPLE_PARAMS["new"]["zero"], "新档",
            )
            with merge_lock:
                run_pipeline(
                    old_csv, new_csv, old_params, new_params,
                    audit_sample_parquet, audit_sample_meta,
                    sources={"mode": "audit-sample"},
                )
            digest = sha256_file(audit_sample_parquet)
            flash(
                "核对样例对照档已生成,内容 SHA-256(见页面第 4 区):" + digest,
                "ok",
            )
        except (MergeError, AuditError) as e:
            flash(f"样例对照档生成失败:{e}。", "error")
        return redirect(url_for("index"))

    @app.get("/download-audit-receipt")
    def download_audit_receipt():
        receipt = os.path.join(SAMPLE_DIR, "sample_receipt.csv")
        if not os.path.exists(receipt):
            abort(404, description="样例回单缺失")
        return send_file(
            receipt,
            as_attachment=True,
            download_name="sample_receipt.csv",
            mimetype="text/csv",
        )

    # -- 回单算法核对 ---------------------------------------------------------

    @app.post("/audit")
    def audit_receipt():
        workdir = tempfile.mkdtemp(prefix="tide-audit-")
        report = None
        try:
            source = (request.form.get("ref_source") or "").strip()
            provided_digest = (request.form.get("digest") or "").strip()
            receipt_field = request.files.get("receipt_file")
            if receipt_field is None or receipt_field.filename == "":
                flash("缺少回单 CSV 文件。", "error")
                return redirect(url_for("index"))
            receipt_path = os.path.join(workdir, "receipt.csv")
            with open(receipt_path, "wb") as out:
                shutil.copyfileobj(receipt_field.stream, out,
                                   length=1024 * 1024)

            if source == "audit_sample":
                ref_path = audit_sample_parquet
                if not os.path.exists(ref_path):
                    flash("样例对照档尚未生成,请先在第 4 区点「生成样例对照档」。",
                          "error")
                    return redirect(url_for("index"))
            else:
                ref_field = request.files.get("ref_file")
                if ref_field is None or ref_field.filename == "":
                    flash("缺少对照档 Parquet 文件。", "error")
                    return redirect(url_for("index"))
                ref_path = os.path.join(workdir, "reference.parquet")
                with open(ref_path, "wb") as out:
                    shutil.copyfileobj(ref_field.stream, out,
                                       length=1024 * 1024)

            # 核对全程读同一份档:先取指纹与摘要,结束前再比对是否换档
            before = stat_snapshot(ref_path)
            try:
                actual_digest = verify_digest(ref_path, provided_digest)
                # 先解析回单与对照档,任一步失败都不出诊断
                result = run_audit(ref_path, receipt_path)
            finally:
                after = stat_snapshot(ref_path)
            stale = is_swapped(before, after)

            report = {
                "result": result,
                "actual_digest": actual_digest,
                "provided_digest": provided_digest or "",
                "stale": stale,
                "source": "audit_sample" if source == "audit_sample" else "upload",
            }
        except DigestMismatchError as e:
            flash(f"摘要不符:所填 {e.provided} 与现档内容 SHA-256"
                  f"({e.actual})不一致,请按现档重跑回单后再核对。", "error")
            return redirect(url_for("index"))
        except AuditError:
            # 读档或解析失败:不出诊断
            logger.warning("audit failed due to reference/receipt read error",
                           exc_info=True)
            flash("读档或解析失败,未出诊断。请检查文件后重试。", "error")
            return redirect(url_for("index"))
        except Exception:
            logger.warning("audit failed unexpectedly", exc_info=True)
            flash("读档或解析失败,未出诊断。请检查文件后重试。", "error")
            return redirect(url_for("index"))
        finally:
            shutil.rmtree(workdir, ignore_errors=True)

        return render_template(
            "index.html",
            max_mb=MAX_CONTENT_MB,
            sample_params=SAMPLE_PARAMS,
            audit_sample_params=AUDIT_SAMPLE_PARAMS,
            meta=load_meta(output_meta),
            sample_meta=load_meta(sample_meta),
            audit_meta=load_meta(audit_sample_meta),
            ref_digest=safe_digest(output_parquet),
            audit_digest=safe_digest(audit_sample_parquet),
            report=report,
        )

    # -- 下载(分块发送,不整载入内存) --------------------------------------

    @app.get("/download")
    def download():
        if not os.path.exists(output_parquet):
            abort(404, description="尚无成功合档的文件")
        return send_file(
            output_parquet,
            as_attachment=True,
            download_name="water_levels.parquet",
            mimetype="application/vnd.apache.parquet",
        )

    @app.get("/download-sample")
    def download_sample():
        if not os.path.exists(sample_parquet):
            abort(404, description="尚未生成样例文件")
        return send_file(
            sample_parquet,
            as_attachment=True,
            download_name="sample_water_levels.parquet",
            mimetype="application/vnd.apache.parquet",
        )

    @app.errorhandler(413)
    def too_large(_e):
        flash(f"上传内容超过 {MAX_CONTENT_MB} MB 限制(可用环境变量调整)。",
              "error")
        return redirect(url_for("index"))

    return app


app = create_app()
