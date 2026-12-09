"""Foreground supervisor for the research pipeline, with an explicit entry allowlist."""
import argparse
import os
import subprocess
import sys
import time

from runtime import REPO, ROOT, LIVE_DIR, CONTROL_LOGS_DIR, initialize_examples

ENTRIES = ("tools/clock_monitor.py", "app/btc_5min_logger.py", "app/btc_prediction_bot.py",
           "app/btc_strategy_selector.py", "tools/shadow_readonly.py",
           "app/btc_price_reversal_shadow.py", "app/predict_shadow_reconcile.py")

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true", help="check files and show plan without starting processes")
    args = parser.parse_args()
    initialize_examples()
    missing = []
    for name, fields in (("live_credentials.env", ("BINANCE_API_KEY", "BINANCE_SECRET_KEY")),
                         ("predict_credentials.env", ("PREDICT_API_KEY",))):
        values = {}
        for line in (LIVE_DIR / name).read_text(encoding="utf-8-sig").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                values[k.strip()] = v.strip()
        missing.extend(field for field in fields if not values.get(field) or values[field].startswith("PASTE_"))
    print("只读研究进程：\n" + "\n".join(ENTRIES))
    if missing:
        print("缺少本地配置字段：" + ", ".join(missing))
        raise SystemExit(1)
    if args.check:
        print("配置字段齐全；未验证 API 资格，未启动进程。")
        return
    env = dict(os.environ, BTC_5MIN_ROOT=str(ROOT), PYTHONUNBUFFERED="1", PYTHONDONTWRITEBYTECODE="1")
    children, handles = [], []
    try:
        for entry in ENTRIES:
            out = (CONTROL_LOGS_DIR / (entry.rsplit("/", 1)[-1] + ".log")).open("ab")
            handles.append(out)
            proc = subprocess.Popen([sys.executable, "-B", "-X", "utf8", str(REPO / entry)],
                                    cwd=REPO, env=env, stdout=out, stderr=subprocess.STDOUT,
                                    creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            children.append((entry, proc))
        print("研究进程已启动。日志在 control/logs；按 Ctrl+C 停止本次启动的进程。", flush=True)
        while True:
            for entry, proc in children:
                if proc.poll() is not None:
                    raise RuntimeError(f"{entry} exited ({proc.returncode}); see its local log")
            time.sleep(1)
    except KeyboardInterrupt:
        print("正在停止本次启动的研究进程。")
    finally:
        for _, proc in children:
            if proc.poll() is None:
                proc.terminate()
        for _, proc in children:
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill(); proc.wait()
        for handle in handles:
            handle.close()

if __name__ == "__main__":
    main()
