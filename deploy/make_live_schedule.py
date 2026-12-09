"""Make the live site's timetable: the scheduled gap as the hour's average, not its median.

    python make_live_schedule.py <schedule dir> <out dir>

SubwaySchedule's headway_min is the median gap between departures in the hour. Where two
services share a platform and arrive in pairs, the median is the short gap inside a pair:
overnight the A at Euclid Av-Rockaway Blvd runs 6 trains an hour (one every 10 min on
average) arriving in pairs, so the median is 2.5 min and an ordinary 10-minute wait is
flagged as four gaps late. Here the gap is 60 / trains (the hour's average), so a platform
counts as overdue against how often trains actually come.

Only the live job on the server reads this (deploy/run-job.sh); the paper's experiments
keep SubwaySchedule's median table. Copies platforms unchanged. Needs pyarrow (the
publisher's venv has it).
"""
import shutil
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pcsv
import pyarrow.parquet as pq


def main(src: str, out: str) -> None:
    src_dir, out_dir = Path(src), Path(out)
    t = pq.read_table(src_dir / "headways")
    trains = pc.cast(t["trains"], pa.float64())
    hourly = pc.round(pc.divide(pa.scalar(60.0), pc.max_element_wise(trains, pa.scalar(1.0))), 2)
    t = t.set_column(t.schema.get_field_index("headway_min"), "headway_min", hourly)

    tmp = out_dir.with_name(out_dir.name + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    (tmp / "headways").mkdir(parents=True)
    pq.write_table(t, tmp / "headways" / "part-00000.parquet")
    pcsv.write_csv(t, tmp / "headways.csv")
    shutil.copytree(src_dir / "platforms", tmp / "platforms")
    if (src_dir / "platforms.csv").exists():
        shutil.copy(src_dir / "platforms.csv", tmp / "platforms.csv")
    # Swap in whole, so the job never reads a half-written table.
    shutil.rmtree(out_dir, ignore_errors=True)
    tmp.rename(out_dir)
    print(f"{out_dir}: {t.num_rows:,} rows, headway_min = 60 / trains")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    main(sys.argv[1], sys.argv[2])
