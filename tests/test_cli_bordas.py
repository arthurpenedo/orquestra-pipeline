import pytest

from orquestra_pipeline.cli import main


@pytest.mark.parametrize("comando", ["rodar", "dbt"])
def test_csv_inexistente_devolve_2_sem_traceback(comando, tmp_path, capsys):
    assert main([comando, "--csv", str(tmp_path / "nao.csv")]) == 2
    assert "CSV não encontrado" in capsys.readouterr().err


def test_rodar_linhas_zero_ou_negativo_devolve_2(tmp_path, capsys):
    for n in ("0", "-5"):
        assert main(["rodar", "--linhas", n, "--db", str(tmp_path / "o.duckdb")]) == 2
        assert "--linhas precisa ser 1 ou mais" in capsys.readouterr().err
    assert not (tmp_path / "o.duckdb").exists()


@pytest.mark.parametrize("cmd", [["rodar", "--linhas", "5"], ["dbt", "--csv", "x.csv"]])
def test_db_que_e_pasta_devolve_2(cmd, tmp_path, capsys):
    assert main([*cmd, "--db", str(tmp_path)]) == 2
    assert "é uma pasta" in capsys.readouterr().err


def test_db_dentro_de_arquivo_devolve_2_sem_traceback(tmp_path, capsys):
    arquivo = tmp_path / "arquivo.txt"
    arquivo.write_text("x", encoding="utf-8")
    assert main(["rodar", "--linhas", "5", "--db", str(arquivo / "o.duckdb")]) == 2
    assert "não consegui criar a pasta" in capsys.readouterr().err


def test_db_em_pasta_inexistente_cria_a_pasta(tmp_path, monkeypatch):
    from orquestra_pipeline import cli

    monkeypatch.setattr(cli, "pipeline", lambda csv, db: {"ok": True})
    db = tmp_path / "nova" / "sub" / "o.duckdb"
    assert main(["rodar", "--linhas", "5", "--db", str(db)]) == 0
    assert db.parent.is_dir()


def test_falha_de_qualidade_vai_para_stderr_e_devolve_1(tmp_path, capsys, monkeypatch):
    from orquestra_pipeline import cli, etapas

    def falha(csv, db):
        raise etapas.QualidadeError("nota_entre_1_e_5")

    monkeypatch.setattr(cli, "pipeline", falha)
    assert main(["rodar", "--linhas", "5", "--db", str(tmp_path / "o.duckdb")]) == 1
    saida = capsys.readouterr()
    assert "falhou na qualidade: nota_entre_1_e_5" in saida.err
    assert saida.out == ""  # a saída padrão fica só para o JSON do resultado
