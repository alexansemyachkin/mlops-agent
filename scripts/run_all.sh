#!/usr/bin/env bash
# Итоговый протокол (то, что попало в отчёт). Логи -> results/logs/
set -x
mkdir -p results/logs
make test > results/logs/make_test.log 2>&1
make seed > results/logs/seed_1.log 2>&1
make seed > results/logs/seed_2.log 2>&1   # повторный seed: число точек не меняется
for cfg in baseline candidate; do
  make eval CONFIG=$cfg SPLIT=eval REPEATS=2 > results/logs/eval_${cfg}_eval.log 2>&1
  make eval CONFIG=$cfg SPLIT=custom REPEATS=2 > results/logs/eval_${cfg}_custom.log 2>&1
done
for c in 1 4 8; do
  make load CONFIG=candidate CONCURRENCY=$c > results/logs/load_candidate_c$c.log 2>&1
done
echo ALLDONE
