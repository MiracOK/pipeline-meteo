import argparse
import logging
import sys

from meteo import config, db
from meteo.batch.extract import extract
from meteo.batch.load import STATS, load_files, raw_files

log = logging.getLogger("meteo.batch")


def parse_args():
    parser = argparse.ArgumentParser(prog="python -m meteo.batch", description="Chargement par lots de l'historique Open-Meteo.")
    parser.add_argument("--offline", action="store_true", help="ne pas appeler l'API, charger la couche brute existante")
    parser.add_argument("--full", action="store_true", help="recharger toute la couche brute en ignorant les checkpoints")
    return parser.parse_args()


def collect_files(conn, offline, full):
    if offline or full:
        return raw_files()
    paths = extract(db.get_checkpoints(conn))
    if not paths:
        log.warning("aucune donnée extraite, chargement de la couche brute existante")
        paths = raw_files()
    return paths


def main():
    config.setup_logging()
    args = parse_args()
    conn = db.connect()
    try:
        db.sync_cities(conn)
        run_id = db.start_run(conn)
        stats = dict.fromkeys(STATS, 0)
        try:
            paths = collect_files(conn, args.offline, args.full)
            log.info("%d fichier(s) à charger%s", len(paths), " (rechargement complet)" if args.full else "")
            stats = load_files(conn, paths, full=args.full)
        except Exception:
            log.exception("échec du lot %d", run_id)
            conn.rollback()
            db.finish_run(conn, run_id, "failed", stats)
            return 1
        db.finish_run(conn, run_id, "success", stats)
        log.info(
            "lot %d terminé : %d lues, %d insérées, %d mises à jour, %d inchangées, %d rejetées",
            run_id, stats["read"], stats["inserted"], stats["updated"], stats["unchanged"], stats["rejected"],
        )
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
