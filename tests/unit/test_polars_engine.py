import polars as pl

from platforms.processing.polars.polars_engine import PolarsConfig, PolarsEngine


def test_read_parquet_allows_mixed_schemas_when_requested(tmp_path):
    old_path = tmp_path / "old.parquet"
    new_path = tmp_path / "new.parquet"
    pl.DataFrame({"symbol": ["FPT"], "report_type": ["financial_brief"]}).write_parquet(
        old_path
    )
    pl.DataFrame({
        "symbol": ["HPG"],
        "report_type": ["financial_brief"],
        "data_json": ['{"equity":{"Năm 2025":"1"}}'],
    }).write_parquet(new_path)
    engine = PolarsEngine(PolarsConfig())

    result = engine.read_parquet(
        f"{tmp_path}/*.parquet",
        allow_missing_columns=True,
    )

    assert result.height == 2
    assert result.columns == ["symbol", "report_type", "data_json"]
    assert result.filter(pl.col("symbol") == "FPT")["data_json"].to_list() == [None]
