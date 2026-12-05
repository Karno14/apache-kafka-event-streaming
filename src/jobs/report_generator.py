"""
Report Generator ETL Job.

Orchestrates the full report lifecycle:
  1. Calculate date range (daily / weekly / monthly)
  2. Load SQL queries from manifest
  3. Loop through dates & execute queries
  4. Export to Excel (.xlsx) or CSV
  5. Upload to OneDrive / SharePoint
  6. Send email notification with file link

Supports region-aware jobs: when ``region_query`` is defined in the
manifest, the job loops per region – exporting, uploading, and collecting
share links – then sends a single summary email with all file links.
"""
from __future__ import annotations

import logging
import os
from typing import Dict, List, Optional, Tuple

import pandas as pd

from ..interfaces.ETLJobBase import ETLJobBase
from ..utils import (
    config_helpers,
    dateutils,
    email_notifier,
    excel_exporter,
    onedrive_uploader,
    query_loader,
)
from ..db.repository import oauth_repository

logger = logging.getLogger(__name__)


class ReportGeneratorJob(ETLJobBase):
    """
    Generic report-generator job.

    Constructor params come from ETLJobBase (job_code, repo, config, logging).
    Extra behaviour is driven entirely by the YAML config sections
    ``REPORT``, ``ONEDRIVE``, ``EMAIL``, ``QUERIES``.
    """

    # ------------------------------------------------------------------
    # Main entry point – called automatically by ETLJobBase lifecycle
    # ------------------------------------------------------------------

    def process(self):
        cfg = self.config

        # ── 1. Resolve schedule & dates ──────────────────────────────
        schedule_type = cfg.get("REPORT", {}).get("SCHEDULE_TYPE", "daily")
        reference_date = cfg.get("REPORT", {}).get("REFERENCE_DATE")  # optional override

        start_date, end_date = dateutils.calculate_date_range(
            schedule_type, reference_date
        )
        self.logger.info(
            f"Schedule: {schedule_type} | Range: {start_date} -> {end_date}"
        )

        # ── 2. Load queries from manifest ────────────────────────────
        manifest_path = cfg.get("QUERIES", {}).get(
            "MANIFEST_PATH", "src/sql/manifest.json"
        )
        all_queries = query_loader.load_all_queries(manifest_path)
        self.logger.info(f"Loaded {len(all_queries)} query/queries from manifest")

        # ── 3. Check if region-aware ─────────────────────────────────
        region_sql = query_loader.load_region_query(manifest_path)
        if region_sql:
            self._process_region_aware(cfg, region_sql, all_queries,
                                       start_date, end_date, schedule_type,
                                       manifest_path)
        else:
            self._process_standard(cfg, all_queries, start_date, end_date,
                                   schedule_type, manifest_path)

        self.logger.info("Report generator job completed successfully")

    # ------------------------------------------------------------------
    # Region-aware processing
    # ------------------------------------------------------------------

    def _process_region_aware(
        self,
        cfg: Dict,
        region_sql: str,
        all_queries: List[Dict],
        start_date: str,
        end_date: str,
        schedule_type: str,
        manifest_path: str,
    ) -> None:
        """Execute queries per region, upload each file, then send one email."""
        self.logger.info("Region-aware mode enabled")

        # ── 3a. Fetch regions ────────────────────────────────────────
        cur = self.conn.cursor()
        try:
            cur.execute(region_sql)
            columns = [d[0] for d in cur.description]
            regions = [dict(zip(columns, row)) for row in cur.fetchall()]
        finally:
            cur.close()
            self.conn.commit()

        self.logger.info(f"Found {len(regions)} region(s) to process")

        # ── 3b. Check for AWB batching config ────────────────────────
        awb_sql_raw = query_loader.load_awb_query(manifest_path)
        batch_size = query_loader.load_batch_size(manifest_path)

        output_format = cfg.get("REPORT", {}).get("OUTPUT_FORMAT", "xlsx").lower()
        file_path_base = cfg.get("REPORT", {}).get("FILE_PATH", "./data/reports")
        os.makedirs(file_path_base, exist_ok=True)

        region_files: List[Dict] = []

        # ── 3c. Loop per region ──────────────────────────────────────
        for idx, region_row in enumerate(regions, 1):
            region = region_row["region"]
            region2 = region_row["region2"]
            upload_url = region_row["upload_url"]
            tgl = region_row["tgl"]

            self.logger.info(
                f"[{idx}/{len(regions)}] Processing region: {region} ({region2})"
            )

            params = {
                "STARTDATE": start_date,
                "ENDDATE": end_date,
                "region": region,
            }

            ext = "xlsx" if output_format == "xlsx" else "csv"
            filename = f"Daily_Report_Delivery_By_{region2}_{tgl}"
            output_file = os.path.join(file_path_base, f"{filename}.{ext}")

            if awb_sql_raw:
                # ── Batched mode: fetch AWB list → batch query ───────
                result_path = self._export_batched(
                    params, awb_sql_raw, all_queries, batch_size,
                    output_file, output_format,
                )
            else:
                # ── Original mode: single query per region ───────────
                sheets_config: List[Tuple[str, str]] = []
                for q in all_queries:
                    rendered_sql = query_loader.inject_parameters(q["sql"], params)
                    sheets_config.append((q["sheet_name"], rendered_sql))

                result_path = excel_exporter.export_report(
                    output_path=output_file,
                    sheets_config=sheets_config,
                    conn=self.conn,
                    output_format=output_format,
                    append=False,
                    format_config={"header_bold": True, "auto_width": True},
                )

            self.logger.info(f"[{region}] Exported -> {result_path}")

            # Upload immediately to region folder
            file_link = self._upload_and_get_link(result_path, upload_url, cfg)

            region_files.append({
                "region": region,
                "filename": f"{filename}.{ext}",
                "link": file_link,
            })
            self.logger.info(f"[{region}] Upload done – link: {file_link}")

        # ── 4. Send single email with all region links ───────────────
        email_enabled = cfg.get("EMAIL", {}).get("ENABLED", True)
        if email_enabled and region_files:
            self._send_region_notification(cfg, schedule_type, start_date,
                                           end_date, region_files)

    # ------------------------------------------------------------------
    # Standard (non-region) processing – original logic
    # ------------------------------------------------------------------

    def _process_standard(
        self,
        cfg: Dict,
        all_queries: List[Dict],
        start_date: str,
        end_date: str,
        schedule_type: str,
        manifest_path: str,
    ) -> None:
        """Original single-file report flow."""
        # ── 3. Build date-looping ranges ─────────────────────────────
        if schedule_type == "daily":
            date_ranges = [(start_date, end_date)]
        else:
            date_ranges = dateutils.generate_looping_dates(start_date, end_date)

        # ── 4. Prepare parameterised queries ─────────────────────────
        sheets_config: List[Tuple[str, str]] = []
        params = {"STARTDATE": start_date, "ENDDATE": end_date}

        for q in all_queries:
            rendered_sql = query_loader.inject_parameters(q["sql"], params)
            sheets_config.append((q["sheet_name"], rendered_sql))
            self.logger.info(
                f"Query '{q['name']}' -> sheet '{q['sheet_name']}' "
                f"(date range: {start_date} -> {end_date})"
            )

        # ── 5. Resolve output path ───────────────────────────────────
        output_format = cfg.get("REPORT", {}).get("OUTPUT_FORMAT", "xlsx").lower()
        file_path_base = cfg.get("REPORT", {}).get("FILE_PATH", "./data/reports")
        filename_tpl = cfg.get("REPORT", {}).get(
            "FILENAME_TEMPLATE",
            "Weekly_Performance_Robot_${STARTDATE}_${ENDDATE}",
        )

        date_stamp = dateutils.date_for_filename(start_date)
        filename = config_helpers.resolve_path(
            filename_tpl,
            {
                "SCHEDULE_TYPE": schedule_type,
                "DATE": date_stamp,
                "STARTDATE": date_stamp,
                "ENDDATE": dateutils.date_for_filename(end_date),
            },
        )
        ext = "xlsx" if output_format == "xlsx" else "csv"
        output_file = os.path.join(file_path_base, f"{filename}.{ext}")
        output_file = config_helpers.resolve_path(output_file, cfg)

        self.logger.info(f"Output: {output_file} (format={output_format})")

        # ── 5½. Load template metadata ────────────────────────────
        manifest_meta = query_loader.load_manifest_meta(manifest_path)
        template_file = manifest_meta.get("template_file")
        template_header_rows = manifest_meta.get("template_header_rows", 1)

        # ── 6. Export report ─────────────────────────────────────────
        result_path = excel_exporter.export_report(
            output_path=output_file,
            sheets_config=sheets_config,
            conn=self.conn,
            output_format=output_format,
            append=False,
            format_config={"header_bold": True, "auto_width": True},
            template_file=template_file,
            template_header_rows=template_header_rows,
        )
        self.logger.info(f"Report exported -> {result_path}")

        # ── 7. Upload to OneDrive / SharePoint ───────────────────────
        upload_folder = cfg.get("ONEDRIVE", {}).get("UPLOAD_FOLDER", "/Reports")

        files_to_upload = []
        if output_format == "csv" and os.path.isdir(result_path):
            for fname in sorted(os.listdir(result_path)):
                if fname.endswith(".csv"):
                    files_to_upload.append(os.path.join(result_path, fname))
        else:
            files_to_upload.append(result_path)

        file_link = ""
        for fpath in files_to_upload:
            upload_result = onedrive_uploader.upload_file(
                file_path=fpath,
                remote_folder=upload_folder,
                conn=self.conn,
                config=cfg,
            )
            file_link = upload_result.get("webUrl", "")
            item_id = upload_result.get("id")
            if item_id:
                try:
                    file_link = onedrive_uploader.create_share_link(
                        item_id=item_id, conn=self.conn, config=cfg,
                    )
                except Exception:
                    self.logger.warning("Could not create share link; using webUrl")

        self.logger.info(f"Upload done – link: {file_link}")

        # ── 8. Send email notification ───────────────────────────────
        email_enabled = cfg.get("EMAIL", {}).get("ENABLED", True)
        if email_enabled:
            self._send_notification(cfg, schedule_type, start_date, end_date,
                                    output_file, file_link)

    # ------------------------------------------------------------------
    # Batched export helper
    # ------------------------------------------------------------------

    def _export_batched(
        self,
        params: Dict,
        awb_sql_raw: str,
        all_queries: List[Dict],
        batch_size: int,
        output_file: str,
        output_format: str,
    ) -> str:
        """
        Fetch AWB list first, then execute the heavy query in batches.

        1. Run lightweight AWB query → list of AWB strings.
        2. Split into chunks of *batch_size*.
        3. For each chunk, run the full query + ``AND aws.awb = ANY(%s)``.
        4. Collect all results into one DataFrame.
        5. Export to Excel.
        """
        # ── Fetch AWB list (lightweight) ─────────────────────────────
        awb_sql = query_loader.inject_parameters(awb_sql_raw, params)
        cur = self.conn.cursor()
        try:
            cur.execute(awb_sql)
            awb_list = [row[0] for row in cur.fetchall()]
        finally:
            cur.close()

        total_awb = len(awb_list)
        total_batches = (total_awb + batch_size - 1) // batch_size
        self.logger.info(
            f"AWB list: {total_awb} items -> {total_batches} batches of {batch_size}"
        )

        # ── Batch loop ───────────────────────────────────────────────
        base_sql = query_loader.inject_parameters(all_queries[0]["sql"], params)
        sheet_name = all_queries[0]["sheet_name"]

        all_dfs: List[pd.DataFrame] = []
        for batch_num, i in enumerate(range(0, total_awb, batch_size), 1):
            batch_awb = awb_list[i : i + batch_size]
            batch_query = base_sql + "\n  AND aws.awb = ANY(%s)"
            df = pd.read_sql(batch_query, self.conn, params=(batch_awb,))
            all_dfs.append(df)
            self.logger.info(
                f"  Batch {batch_num}/{total_batches}: "
                f"{len(batch_awb)} AWB -> {len(df)} rows"
            )

        if not all_dfs:
            self.logger.warning("No data returned from any batch")
            # Write empty file
            combined = pd.DataFrame()
        else:
            combined = pd.concat(all_dfs, ignore_index=True)

        self.logger.info(f"Total rows collected: {len(combined)}")

        # ── Export to Excel ──────────────────────────────────────────
        os.makedirs(os.path.dirname(output_file) or ".", exist_ok=True)
        with pd.ExcelWriter(output_file, engine="xlsxwriter") as writer:
            combined.to_excel(writer, sheet_name=sheet_name[:31], index=False)
            ws = writer.sheets[sheet_name[:31]]
            # Auto-width columns
            for col_num, col_name in enumerate(combined.columns):
                col_max = combined[col_name].astype(str).str.len().max()
                col_max = 0 if pd.isna(col_max) else int(col_max)
                col_max = max(col_max, len(str(col_name)))
                ws.set_column(col_num, col_num, min(col_max + 2, 50))

        return os.path.abspath(output_file)

    # ------------------------------------------------------------------
    # Upload helper
    # ------------------------------------------------------------------

    def _upload_and_get_link(
        self, file_path: str, remote_folder: str, cfg: Dict,
    ) -> str:
        """Upload a file and return its share link."""
        upload_result = onedrive_uploader.upload_file(
            file_path=file_path,
            remote_folder=remote_folder,
            conn=self.conn,
            config=cfg,
        )

        file_link = upload_result.get("webUrl", "")
        item_id = upload_result.get("id")
        if item_id:
            try:
                file_link = onedrive_uploader.create_share_link(
                    item_id=item_id, conn=self.conn, config=cfg,
                )
            except Exception:
                self.logger.warning("Could not create share link; using webUrl")

        return file_link

    # ------------------------------------------------------------------
    # Email helpers
    # ------------------------------------------------------------------

    def _send_notification(
        self,
        cfg: Dict,
        schedule_type: str,
        start_date: str,
        end_date: str,
        output_file: str,
        file_link: str,
    ) -> None:
        """Look up SMTP config + recipients from DB and send the report email."""
        smtp_cfg = oauth_repository.get_smtp_config(
            self.conn, "DAR_WEEKLY_PEFORMANCE_ROBOTIC.kjb"
        )

        if not smtp_cfg or not smtp_cfg.get("email"):
            self.logger.warning("No SMTP config found – skipping notification")
            return

        to_email  = smtp_cfg["email"]
        cc_email  = smtp_cfg.get("cc_email")
        bcc_email = smtp_cfg.get("bcc_email")

        template_path = cfg.get("EMAIL", {}).get(
            "TEMPLATE_PATH", "config/config/email_template.jinja2"
        )
        report_date = dateutils.format_date(start_date, "%d %B %Y")
        generated_at = dateutils.now_jakarta().strftime("%Y-%m-%d %H:%M:%S")

        subject = (
            f"Anteraja {schedule_type.capitalize()} Report "
            f"({dateutils.format_date(start_date, '%d-%m-%Y')})"
        )

        context = {
            "report_title":  f"Robot Performance – {schedule_type.capitalize()}",
            "schedule_type":  schedule_type,
            "report_date":    report_date,
            "start_date":     start_date,
            "end_date":       end_date,
            "file_name":      os.path.basename(output_file),
            "file_link":      file_link,
            "generated_at":   generated_at,
        }

        email_notifier.send_report_email(
            template_path=template_path,
            to_email=to_email,
            cc_email=cc_email,
            bcc_email=bcc_email,
            subject=subject,
            context=context,
            from_email="ANTERAJA INFO <internal.info@anteraja.id>",
            smtp_host=smtp_cfg["host"],
            smtp_port=smtp_cfg.get("port", 587),
            username=smtp_cfg["username"],
            password=smtp_cfg["password"],
        )

    def _send_region_notification(
        self,
        cfg: Dict,
        schedule_type: str,
        start_date: str,
        end_date: str,
        region_files: List[Dict],
    ) -> None:
        """Send a single summary email with all region file links."""
        smtp_cfg = oauth_repository.get_smtp_config(
            self.conn, "DAILY_DETAIL_DELIVERY_AUDIT"
        )

        if not smtp_cfg or not smtp_cfg.get("email"):
            self.logger.warning("No SMTP config found – skipping notification")
            return

        to_email  = smtp_cfg["email"]
        cc_email  = smtp_cfg.get("cc_email")
        bcc_email = smtp_cfg.get("bcc_email")

        template_path = cfg.get("EMAIL", {}).get(
            "TEMPLATE_PATH", "config/config/email_template.jinja2"
        )
        report_date = dateutils.format_date(start_date, "%d %B %Y")
        generated_at = dateutils.now_jakarta().strftime("%Y-%m-%d %H:%M:%S")

        subject = (
            f"Anteraja Daily Detail Delivery Audit Report "
            f"({dateutils.format_date(start_date, '%d-%m-%Y')})"
        )

        context = {
            "report_title":   "Daily Detail Delivery Audit Report",
            "schedule_type":  schedule_type,
            "report_date":    report_date,
            "start_date":     start_date,
            "end_date":       end_date,
            "generated_at":   generated_at,
            "region_files":   region_files,
        }

        email_notifier.send_report_email(
            template_path=template_path,
            to_email=to_email,
            cc_email=cc_email,
            bcc_email=bcc_email,
            subject=subject,
            context=context,
            from_email="ANTERAJA INFO <internal.info@anteraja.id>",
            smtp_host=smtp_cfg["host"],
            smtp_port=smtp_cfg.get("port", 587),
            username=smtp_cfg["username"],
            password=smtp_cfg["password"],
        )
