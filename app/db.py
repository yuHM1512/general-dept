from __future__ import annotations

import threading

from sqlalchemy import inspect, text
from sqlmodel import Session, SQLModel, create_engine

from app.settings import settings
from app.services import classify_group, normalize_department, normalize_don_vi
import app.audit_models as _audit_models  # noqa: F401 – registers audit tables in SQLModel.metadata
import app.survey_models as _survey_models  # noqa: F401 – registers survey tables in SQLModel.metadata
import app.mtcl.models as _mtcl_models  # noqa: F401 – registers MTCL tables in SQLModel.metadata
import app.pccc.models as _pccc_models  # noqa: F401 – registers PCCC tables in SQLModel.metadata
import app.ia_models as _ia_models  # noqa: F401 – registers IA tables in SQLModel.metadata
import app.check_cong.models as _check_cong_models  # noqa: F401 – registers check_cong tables
import app.output_compare.models as _output_compare_models  # noqa: F401 – registers rcp_hanging_output
import app.customer.models as _customer_models  # noqa: F401 – registers customer tables

engine = create_engine(
    settings.database_url,
    pool_pre_ping=True,
    connect_args={"connect_timeout": settings.db_connect_timeout},
)

_avg_salary_url = settings.avg_salary_database_url or settings.database_url
avg_salary_engine = create_engine(
    _avg_salary_url,
    pool_pre_ping=True,
    connect_args={"connect_timeout": settings.db_connect_timeout},
) if _avg_salary_url != settings.database_url else engine


_schema_lock = threading.Lock()
_schema_ready = False


def create_db_and_tables(force: bool = False) -> None:
    """Migrate + seed idempotent. Chỉ chạy thật 1 lần / process (~0,3–0,5 s mỗi lần);
    các route gọi lại hàm này sẽ trả về ngay. force=True để chạy lại."""
    global _schema_ready
    if _schema_ready and not force:
        return
    with _schema_lock:
        if _schema_ready and not force:
            return
        _create_db_and_tables()
        _schema_ready = True


def _create_db_and_tables() -> None:
    _apply_rename_migrations()   # rename old table names → new names BEFORE create_all
    SQLModel.metadata.create_all(engine)
    _apply_light_migrations()
    _migrate_to_bien()
    from app.audit_seed import seed_if_empty, sync_org_units, sync_tieu_chi_guidance
    seed_if_empty(engine)
    sync_org_units(engine)
    sync_tieu_chi_guidance(engine)
    from app.pccc.seed import sync_master_data as sync_pccc_master_data
    sync_pccc_master_data(engine)
    from app.customer.service import seed_danh_muc
    seed_danh_muc(engine)


def _apply_rename_migrations() -> None:
    """
    Rename tables from old naming scheme to new.
    Each rename is idempotent: runs only when old name exists AND new name does not.
    """
    renames = [
        # RCP tables
        ("payrollrow",      "rcp_payrollrow"),
        ("ingestjob",       "rcp_ingestjob"),
        ("hanging_line",    "rcp_hanging_line"),
        # Audit 5S tables
        ("audit_don_vi",        "audit_5s_don_vi"),
        ("audit_bo_phan",       "audit_5s_bo_phan"),
        ("audit_linh_vuc",      "audit_5s_linh_vuc"),
        ("audit_tieu_chi",      "audit_5s_tieu_chi"),
        ("audit_ap_dung",       "audit_5s_ap_dung"),
        ("audit_dot_kiem_tra",  "audit_5s_dot_kiem_tra"),
        ("audit_phieu_kiem_tra","audit_5s_phieu_kiem_tra"),
        ("audit_chi_tiet_diem", "audit_5s_chi_tiet_diem"),
    ]
    with engine.begin() as conn:
        for old, new in renames:
            conn.execute(text(f"""
                DO $$ BEGIN
                  IF EXISTS (SELECT FROM pg_tables WHERE schemaname='public' AND tablename='{old}')
                  AND NOT EXISTS (SELECT FROM pg_tables WHERE schemaname='public' AND tablename='{new}')
                  THEN ALTER TABLE {old} RENAME TO {new};
                  END IF;
                END $$;
            """))


def _apply_light_migrations() -> None:
    """
    SQLModel's create_all() does not alter existing tables. This project uses a
    small, non-destructive migration helper so new columns can be added without
    requiring a full Alembic setup.
    """
    with engine.begin() as conn:
        # Inspect on the migration connection so DDL locks cannot block us.
        insp = inspect(conn)
        if "customer_email_khac" in insp.get_table_names():
            conn.execute(text("ALTER TABLE customer_email_khac ADD COLUMN IF NOT EXISTS chuc_vu VARCHAR(120) NOT NULL DEFAULT ''"))
        if "rcp_ingestjob" in insp.get_table_names():
            cols = {c["name"] for c in insp.get_columns("rcp_ingestjob")}
            if "processed_rows" not in cols:
                conn.execute(
                    text(
                        "ALTER TABLE rcp_ingestjob "
                        "ADD COLUMN processed_rows INTEGER NOT NULL DEFAULT 0"
                    )
                )
        if "rcp_payrollrow" in insp.get_table_names():
            cols = {c["name"] for c in insp.get_columns("rcp_payrollrow")}
            if "ttbp" not in cols:
                conn.execute(text("ALTER TABLE rcp_payrollrow ADD COLUMN ttbp TEXT NOT NULL DEFAULT ''"))
            if "full_name" not in cols:
                conn.execute(text("ALTER TABLE rcp_payrollrow ADD COLUMN full_name TEXT NOT NULL DEFAULT ''"))
            if "don_vi" not in cols:
                conn.execute(text("ALTER TABLE rcp_payrollrow ADD COLUMN don_vi TEXT NOT NULL DEFAULT ''"))
                if "ttbp" in cols:
                    conn.execute(text("UPDATE rcp_payrollrow SET don_vi = ttbp WHERE don_vi = ''"))
            if "co_so" not in cols:
                conn.execute(text("ALTER TABLE rcp_payrollrow ADD COLUMN co_so TEXT NOT NULL DEFAULT ''"))

            # Re-derive co_so from don_vi (DT → Duy Trung, else → Mẹ Nhu)
            conn.execute(
                text(
                    "UPDATE rcp_payrollrow "
                    "SET co_so = CASE WHEN TRIM(don_vi) = 'DT' THEN 'Duy Trung' ELSE 'Mẹ Nhu' END "
                    "WHERE co_so != CASE WHEN TRIM(don_vi) = 'DT' THEN 'Duy Trung' ELSE 'Mẹ Nhu' END"
                )
            )

            conn.execute(
                text(
                    "CREATE UNIQUE INDEX IF NOT EXISTS ux_payrollrow_year_month_manv "
                    "ON rcp_payrollrow(year, month, manv)"
                )
            )
            rows = conn.execute(
                text("SELECT id, department, job_title, group_name FROM rcp_payrollrow")
            ).mappings()
            updates = []
            for row in rows:
                department = normalize_department(row["department"] or "")
                group_name = classify_group(department, row["job_title"] or "")
                if (row["department"] or "") != department or (row["group_name"] or "") != group_name:
                    updates.append({"id": row["id"], "department": department, "group_name": group_name})
            if updates:
                conn.execute(
                    text(
                        "UPDATE rcp_payrollrow "
                        "SET department = :department, group_name = :group_name "
                        "WHERE id = :id"
                    ),
                    updates,
                )

            # Normalize don_vi aliases (e.g. "XN V2" → "XNV2")
            conn.execute(
                text(
                    "UPDATE rcp_payrollrow SET don_vi = :new_val "
                    "WHERE don_vi = :old_val"
                ),
                [{"old_val": old, "new_val": new} for old, new in [("XN V2", "XNV2")]],
            )

        if "rcp_hanging_line" in insp.get_table_names():
            cols = {c["name"] for c in insp.get_columns("rcp_hanging_line")}
            if "ngay_ap_dung" not in cols:
                conn.execute(text("ALTER TABLE rcp_hanging_line ADD COLUMN ngay_ap_dung DATE NOT NULL DEFAULT CURRENT_DATE"))
            if "created_at" not in cols:
                conn.execute(text("ALTER TABLE rcp_hanging_line ADD COLUMN created_at TIMESTAMP NOT NULL DEFAULT NOW()"))

            hanging_rows = conn.execute(
                text("SELECT id, don_vi, department FROM rcp_hanging_line ORDER BY id")
            ).mappings()
            seen_hanging = set()
            hanging_delete_ids = []
            hanging_updates = []
            for row in hanging_rows:
                department = normalize_department(row["department"] or "")
                key = ((row["don_vi"] or "").strip(), department)
                if key in seen_hanging:
                    hanging_delete_ids.append({"id": row["id"]})
                    continue
                seen_hanging.add(key)
                if (row["department"] or "") != department:
                    hanging_updates.append({"id": row["id"], "department": department})
            if hanging_delete_ids:
                conn.execute(text("DELETE FROM rcp_hanging_line WHERE id = :id"), hanging_delete_ids)
            if hanging_updates:
                conn.execute(
                    text("UPDATE rcp_hanging_line SET department = :department WHERE id = :id"),
                    hanging_updates,
                )
            conn.execute(
                text(
                    "CREATE UNIQUE INDEX IF NOT EXISTS ux_hanging_line_don_vi_department "
                    "ON rcp_hanging_line(don_vi, department)"
                )
            )

        # Add ky (period) column to audit_5s_dot_kiem_tra if missing
        if "audit_5s_dot_kiem_tra" in insp.get_table_names():
            cols = {c["name"] for c in insp.get_columns("audit_5s_dot_kiem_tra")}
            if "ky" not in cols:
                conn.execute(
                    text("ALTER TABLE audit_5s_dot_kiem_tra ADD COLUMN ky VARCHAR(7) NOT NULL DEFAULT ''")
                )
            if "ma_nv_nguoi_kiem_tra" in cols:
                conn.execute(
                    text(
                        "UPDATE audit_5s_dot_kiem_tra "
                        "SET nguoi_kiem_tra = ma_nv_nguoi_kiem_tra "
                        "WHERE ma_nv_nguoi_kiem_tra IS NOT NULL AND ma_nv_nguoi_kiem_tra <> ''"
                    )
                )
                conn.execute(
                    text("ALTER TABLE audit_5s_dot_kiem_tra DROP COLUMN ma_nv_nguoi_kiem_tra")
                )

        if "audit_5s_phieu_kiem_tra" in insp.get_table_names():
            cols = {c["name"] for c in insp.get_columns("audit_5s_phieu_kiem_tra")}
            if "ma_nv_nguoi_kiem_tra" in cols:
                conn.execute(
                    text(
                        "UPDATE audit_5s_phieu_kiem_tra "
                        "SET nguoi_kiem_tra = ma_nv_nguoi_kiem_tra "
                        "WHERE ma_nv_nguoi_kiem_tra IS NOT NULL AND ma_nv_nguoi_kiem_tra <> ''"
                    )
                )
                conn.execute(
                    text("ALTER TABLE audit_5s_phieu_kiem_tra DROP COLUMN ma_nv_nguoi_kiem_tra")
                )

        # Backfill dot_id for phieus that predate the dot_kiem_tra link
        if ("audit_5s_phieu_kiem_tra" in insp.get_table_names()
                and "audit_5s_dot_kiem_tra" in insp.get_table_names()):
            orphans = conn.execute(
                text("SELECT id, created_at FROM audit_5s_phieu_kiem_tra WHERE dot_id IS NULL")
            ).fetchall()
            for row in orphans:
                ca = row.created_at
                ky = f"{ca.year}-{ca.month:02d}"
                existing = conn.execute(
                    text("SELECT id FROM audit_5s_dot_kiem_tra WHERE ky = :ky"), {"ky": ky}
                ).fetchone()
                if existing:
                    dot_id = existing[0]
                else:
                    dot_id = conn.execute(
                        text(
                            "INSERT INTO audit_5s_dot_kiem_tra (ky, ngay_kiem_tra, created_at) "
                            "VALUES (:ky, :ngay, NOW()) RETURNING id"
                        ),
                        {"ky": ky, "ngay": ca.date()},
                    ).fetchone()[0]
                conn.execute(
                    text("UPDATE audit_5s_phieu_kiem_tra SET dot_id = :dot_id WHERE id = :id"),
                    {"dot_id": dot_id, "id": row.id},
                )

        # Add active + bien_id columns to audit_5s_tieu_chi if missing
        if "audit_5s_tieu_chi" in insp.get_table_names():
            cols = {c["name"] for c in insp.get_columns("audit_5s_tieu_chi")}
            if "active" not in cols:
                conn.execute(
                    text("ALTER TABLE audit_5s_tieu_chi ADD COLUMN active BOOLEAN NOT NULL DEFAULT TRUE")
                )
            if "bien_id" not in cols:
                conn.execute(
                    text("ALTER TABLE audit_5s_tieu_chi ADD COLUMN bien_id INTEGER REFERENCES audit_5s_bien(id)")
                )
            if "huong_dan" not in cols:
                conn.execute(text("ALTER TABLE audit_5s_tieu_chi ADD COLUMN IF NOT EXISTS huong_dan TEXT"))

        if "audit_5s_chi_tiet_diem" in insp.get_table_names():
            cols_info = {c["name"]: c for c in insp.get_columns("audit_5s_chi_tiet_diem")}
            if "hinh_anh" not in cols_info:
                conn.execute(text("ALTER TABLE audit_5s_chi_tiet_diem ADD COLUMN hinh_anh TEXT"))
            if cols_info.get("diem", {}).get("nullable") is False:
                conn.execute(text("ALTER TABLE audit_5s_chi_tiet_diem ALTER COLUMN diem DROP NOT NULL"))

        if "audit_5s_hdkp" in insp.get_table_names():
            cols = {c["name"] for c in insp.get_columns("audit_5s_hdkp")}
            if "created_by" not in cols:
                conn.execute(text("ALTER TABLE audit_5s_hdkp ADD COLUMN created_by VARCHAR(16) NOT NULL DEFAULT ''"))
            if "updated_by" not in cols:
                conn.execute(text("ALTER TABLE audit_5s_hdkp ADD COLUMN updated_by VARCHAR(16) NOT NULL DEFAULT ''"))

        # Ảnh minh chứng khắc phục cho HĐKP (5S + IA)
        for table in ("audit_5s_hdkp", "ia_cap"):
            if table in insp.get_table_names():
                cols = {c["name"] for c in insp.get_columns(table)}
                if "hinh_anh_minh_chung" not in cols:
                    conn.execute(text(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS hinh_anh_minh_chung TEXT"))

        # Add employee settings columns if missing
        if "general_employees" in insp.get_table_names():
            cols = {c["name"] for c in insp.get_columns("general_employees")}
            if "email" not in cols:
                conn.execute(
                    text("ALTER TABLE general_employees ADD COLUMN IF NOT EXISTS email VARCHAR(254) NOT NULL DEFAULT ''")
                )
            if "role" not in cols:
                conn.execute(
                    text("ALTER TABLE general_employees ADD COLUMN role VARCHAR(20) NOT NULL DEFAULT 'user'")
                )

        if "mtcl_company" in insp.get_table_names():
            conn.execute(text("ALTER TABLE mtcl_company ADD COLUMN IF NOT EXISTS name_tgd TEXT"))
            conn.execute(text("ALTER TABLE mtcl_company ADD COLUMN IF NOT EXISTS name_ptgd TEXT"))
            conn.execute(text("CREATE INDEX IF NOT EXISTS ix_mtcl_company_nam ON mtcl_company(nam)"))
            conn.execute(text("CREATE SEQUENCE IF NOT EXISTS mtcl_company_id_seq"))
            conn.execute(text(
                "SELECT setval('mtcl_company_id_seq', "
                "COALESCE((SELECT MAX(id) FROM mtcl_company), 1), "
                "(SELECT MAX(id) FROM mtcl_company) IS NOT NULL)"
            ))
            conn.execute(text(
                "ALTER TABLE mtcl_company ALTER COLUMN id SET DEFAULT nextval('mtcl_company_id_seq')"
            ))
            conn.execute(text("ALTER SEQUENCE mtcl_company_id_seq OWNED BY mtcl_company.id"))
        if "mtcl_depart" in insp.get_table_names():
            conn.execute(text("ALTER TABLE mtcl_depart ADD COLUMN IF NOT EXISTS link_mtcl TEXT"))
            conn.execute(text("ALTER TABLE mtcl_depart ADD COLUMN IF NOT EXISTS name_tp TEXT"))
            conn.execute(text("CREATE INDEX IF NOT EXISTS ix_mtcl_depart_nam ON mtcl_depart(nam)"))
            conn.execute(text("CREATE INDEX IF NOT EXISTS ix_mtcl_depart_id_depart ON mtcl_depart(id_depart)"))
            conn.execute(text("CREATE SEQUENCE IF NOT EXISTS mtcl_depart_id_seq"))
            conn.execute(text(
                "SELECT setval('mtcl_depart_id_seq', "
                "COALESCE((SELECT MAX(id) FROM mtcl_depart), 1), "
                "(SELECT MAX(id) FROM mtcl_depart) IS NOT NULL)"
            ))
            conn.execute(text(
                "ALTER TABLE mtcl_depart ALTER COLUMN id SET DEFAULT nextval('mtcl_depart_id_seq')"
            ))
            conn.execute(text("ALTER SEQUENCE mtcl_depart_id_seq OWNED BY mtcl_depart.id"))
        if "sd_so_do_details" in insp.get_table_names():
            cols = {c["name"] for c in insp.get_columns("sd_so_do_details")}
            if "pos_x" not in cols:
                conn.execute(text("ALTER TABLE sd_so_do_details ADD COLUMN IF NOT EXISTS pos_x DOUBLE PRECISION"))
            if "pos_y" not in cols:
                conn.execute(text("ALTER TABLE sd_so_do_details ADD COLUMN IF NOT EXISTS pos_y DOUBLE PRECISION"))
            if "id_cap_bac" not in cols:
                conn.execute(text("ALTER TABLE sd_so_do_details ADD COLUMN IF NOT EXISTS id_cap_bac INTEGER"))
            if "id_vai_tro" not in cols:
                conn.execute(text("ALTER TABLE sd_so_do_details ADD COLUMN IF NOT EXISTS id_vai_tro INTEGER"))
                conn.execute(text("CREATE INDEX IF NOT EXISTS ix_sd_so_do_details_id_vai_tro ON sd_so_do_details(id_vai_tro)"))
            if "z_index" not in cols:
                conn.execute(text("ALTER TABLE sd_so_do_details ADD COLUMN IF NOT EXISTS z_index INTEGER"))

        if "sd_chuc_vu_vai_tro" in insp.get_table_names():
            cols = {c["name"] for c in insp.get_columns("sd_chuc_vu_vai_tro")}
            if "id_depart" in cols:
                conn.execute(text("DROP INDEX IF EXISTS ix_sd_chuc_vu_vai_tro_id_depart"))
                conn.execute(text("ALTER TABLE sd_chuc_vu_vai_tro DROP COLUMN IF EXISTS id_depart"))

        if "sd_so_do_details" in insp.get_table_names():
            cols = {c["name"] for c in insp.get_columns("sd_so_do_details")}
            if "cap" not in cols:
                conn.execute(text("ALTER TABLE sd_so_do_details ADD COLUMN cap INTEGER"))

        if "pccc_kiem_dem" in insp.get_table_names():
            cols = {c["name"] for c in insp.get_columns("pccc_kiem_dem")}
            if "xac_nhan_by" not in cols:
                conn.execute(
                    text("ALTER TABLE pccc_kiem_dem ADD COLUMN xac_nhan_by VARCHAR(16) NOT NULL DEFAULT ''")
                )
            if "xac_nhan_at" not in cols:
                conn.execute(text("ALTER TABLE pccc_kiem_dem ADD COLUMN xac_nhan_at TIMESTAMP"))
            conn.execute(
                text("CREATE INDEX IF NOT EXISTS ix_pccc_kiem_dem_xac_nhan_at ON pccc_kiem_dem(xac_nhan_at)")
            )

        if "pccc_phan_cong" in insp.get_table_names():
            cols = {c["name"] for c in insp.get_columns("pccc_phan_cong")}
            if "bo_phan_id" not in cols:
                conn.execute(text(
                    "ALTER TABLE pccc_phan_cong ADD COLUMN bo_phan_id INTEGER "
                    "REFERENCES pccc_bo_phan(id)"
                ))
            conn.execute(text(
                "ALTER TABLE pccc_phan_cong "
                "DROP CONSTRAINT IF EXISTS uq_pccc_phan_cong_don_vi_nhan_vien"
            ))
            conn.execute(text(
                "ALTER TABLE pccc_phan_cong "
                "DROP CONSTRAINT IF EXISTS uq_pccc_phan_cong_don_vi_vai_tro"
            ))
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS ix_pccc_phan_cong_bo_phan_id "
                "ON pccc_phan_cong(bo_phan_id)"
            ))
            conn.execute(text(
                "CREATE UNIQUE INDEX IF NOT EXISTS ux_pccc_phan_cong_unit_role "
                "ON pccc_phan_cong(don_vi_id, vai_tro) WHERE bo_phan_id IS NULL"
            ))
            conn.execute(text(
                "CREATE UNIQUE INDEX IF NOT EXISTS ux_pccc_phan_cong_department_role "
                "ON pccc_phan_cong(bo_phan_id, vai_tro) WHERE bo_phan_id IS NOT NULL"
            ))

        if "sd_so_do_arrows" in insp.get_table_names():
            cols = {c["name"] for c in insp.get_columns("sd_so_do_arrows")}
            if "points_json" not in cols:
                conn.execute(text("ALTER TABLE sd_so_do_arrows ADD COLUMN points_json TEXT"))
            if "shape_type" not in cols:
                conn.execute(text(
                    "ALTER TABLE sd_so_do_arrows ADD COLUMN shape_type VARCHAR(10) NOT NULL DEFAULT 'arrow'"
                ))
            if "color" not in cols:
                conn.execute(text(
                    "ALTER TABLE sd_so_do_arrows ADD COLUMN color VARCHAR(16) NOT NULL DEFAULT '#1A1C1D'"
                ))
                # Dữ liệu cũ: giữ đúng màu hiển thị theo loại nối trước đây (cap đen, báo cáo xanh, hỗ trợ cam).
                conn.execute(text("UPDATE sd_so_do_arrows SET color = '#1a73e8' WHERE kind = 'bao_cao'"))
                conn.execute(text("UPDATE sd_so_do_arrows SET color = '#e67e22' WHERE kind = 'ho_tro'"))
            if "dash" not in cols:
                conn.execute(text("ALTER TABLE sd_so_do_arrows ADD COLUMN dash VARCHAR(20)"))
                conn.execute(text("UPDATE sd_so_do_arrows SET dash = '6 5' WHERE kind = 'ho_tro'"))
            if "z_index" not in cols:
                conn.execute(text("ALTER TABLE sd_so_do_arrows ADD COLUMN z_index INTEGER NOT NULL DEFAULT 0"))
            if "content" not in cols:
                conn.execute(text("ALTER TABLE sd_so_do_arrows ADD COLUMN content TEXT"))

        if "cong_giai_lao" in insp.get_table_names():
            cols = {c["name"] for c in insp.get_columns("cong_giai_lao")}
            if "thu_tu" not in cols:
                conn.execute(text("ALTER TABLE cong_giai_lao ADD COLUMN thu_tu INTEGER"))
            conn.execute(
                text("CREATE INDEX IF NOT EXISTS ix_cong_giai_lao_id_depart ON cong_giai_lao(id_depart)")
            )
            # Một sheet có nhiều khung giờ giải lao, không còn khóa duy nhất theo tên sheet.
            conn.execute(text("DROP INDEX IF EXISTS ux_cong_giai_lao_depart_sheet"))
            conn.execute(
                text(
                    "CREATE INDEX IF NOT EXISTS ix_cong_giai_lao_depart_sheet "
                    "ON cong_giai_lao(id_depart, sheet_name)"
                )
            )


def _migrate_to_bien() -> None:
    """
    One-time migration: replace the old flat TRUC_QUAN tieu_chi (IDs 14-33,
    5 generic criteria per linh_vuc) with the biển-based structure
    (20 biển × 5 criteria = IDs 14-113).  Idempotent: skips when audit_5s_bien
    already has rows.
    """
    insp = inspect(engine)
    if "audit_5s_bien" not in insp.get_table_names():
        return
    with engine.begin() as conn:
        bien_count = conn.execute(text("SELECT COUNT(*) FROM audit_5s_bien")).scalar()
        if bien_count and bien_count > 0:
            return  # Already migrated or fresh DB will be seeded normally

        # Check old flat TRUC_QUAN tieu_chi still exist
        old_count = conn.execute(
            text("SELECT COUNT(*) FROM audit_5s_tieu_chi WHERE id BETWEEN 14 AND 33")
        ).scalar()
        if not old_count:
            return  # Nothing to migrate

        from app.audit_seed import BIEN_DATA, TIEU_CHI_DATA, AP_DUNG_DATA

        # Remove old scoring detail, assignments, and tieu_chi (IDs 14-33)
        conn.execute(text("DELETE FROM audit_5s_chi_tiet_diem WHERE tieu_chi_id BETWEEN 14 AND 33"))
        conn.execute(text("DELETE FROM audit_5s_ap_dung WHERE tieu_chi_id BETWEEN 14 AND 33"))
        conn.execute(text("DELETE FROM audit_5s_tieu_chi WHERE id BETWEEN 14 AND 33"))

        # Seed biển
        conn.execute(
            text(
                "INSERT INTO audit_5s_bien (id, linh_vuc_id, ten_goi, mo_ta, kich_thuoc, so_thu_tu) "
                "VALUES (:id, :linh_vuc_id, :ten_goi, :mo_ta, :kich_thuoc, :so_thu_tu)"
            ),
            [{"id": i, "linh_vuc_id": lv, "ten_goi": tg, "mo_ta": mt, "kich_thuoc": kt, "so_thu_tu": st}
             for i, lv, tg, mt, kt, st in BIEN_DATA],
        )

        # Seed new TRUC_QUAN tieu_chi (IDs 14-113)
        tv_tc = [(i, lv, bi, n, nd) for i, lv, bi, n, nd in TIEU_CHI_DATA if bi is not None]
        conn.execute(
            text(
                "INSERT INTO audit_5s_tieu_chi (id, linh_vuc_id, bien_id, so_thu_tu, noi_dung, active) "
                "VALUES (:id, :linh_vuc_id, :bien_id, :so_thu_tu, :noi_dung, TRUE)"
            ),
            [{"id": i, "linh_vuc_id": lv, "bien_id": bi, "so_thu_tu": n, "noi_dung": nd}
             for i, lv, bi, n, nd in tv_tc],
        )

        # Restore ap_dung for new tieu_chi IDs
        new_ids = {i for i, *_ in tv_tc}
        conn.execute(
            text(
                "INSERT INTO audit_5s_ap_dung (bo_phan_id, tieu_chi_id) "
                "VALUES (:bo_phan_id, :tieu_chi_id) ON CONFLICT DO NOTHING"
            ),
            [{"bo_phan_id": bp, "tieu_chi_id": tc} for bp, tc in AP_DUNG_DATA if tc in new_ids],
        )

        # Update sequences
        for tbl, col in [("audit_5s_bien", "id"), ("audit_5s_tieu_chi", "id")]:
            conn.execute(
                text(
                    f"SELECT setval(pg_get_serial_sequence('{tbl}', '{col}'), "
                    f"(SELECT MAX({col}) FROM {tbl}))"
                )
            )


def get_session():
    with Session(engine) as session:
        yield session
