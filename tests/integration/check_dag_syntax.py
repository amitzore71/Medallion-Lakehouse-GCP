from __future__ import annotations

from pathlib import Path


def main() -> None:
    repo_root = Path(__file__).resolve().parents[2]
    dag_dir = repo_root / "airflow" / "dags"
    dag_files = sorted(dag_dir.glob("*.py"))
    failures: list[str] = []

    for file in dag_files:
        try:
            source = file.read_text(encoding="utf-8")
            compile(source, str(file), "exec")
        except SyntaxError as exc:
            failures.append(f"{file}: {exc}")

    if failures:
        details = "\n".join(failures)
        raise SystemExit(f"DAG syntax check failed:\n{details}")

    print(f"Checked {len(dag_files)} DAG files successfully.")


if __name__ == "__main__":
    main()
