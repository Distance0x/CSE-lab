#!/usr/bin/env bash
pass=true
logfile="build/test_results.log"
rm -f "$logfile"
echo "Running RaftTestPart4.BasicSnapshot 10 times..." | tee -a "$logfile"
passed_count=0
failed_round=0
for i in $(seq 1 10); do
  echo "=== Round $i ===" | tee -a "$logfile"
  tmpfile=$(mktemp)
  ./build/test/raft_test --gtest_filter=RaftTestPart4.BasicSnapshot --gtest_break_on_failure >"$tmpfile" 2>&1
  exit_code=$?

  # extract quick summary (PASSED/FAILED and time)
  # gtest prints something like: "[  PASSED  ] 1 test." and "Total Test time (real) = 2.36 sec"
  passed_line=$(grep -E "\[\s*PASSED\s*\]" "$tmpfile" | tail -n1)
  time_line=$(grep -E "Total Test time \(real\)" "$tmpfile" | tail -n1)

  if [ $exit_code -eq 0 ]; then
    ((passed_count++))
    echo "Round $i: PASS" | tee -a "$logfile"
    if [ -n "$time_line" ]; then
      echo "Round $i: $time_line" | tee -a "$logfile"
    fi
  else
    pass=false
    failed_round=$i
    echo "Round $i: FAIL" | tee -a "$logfile"
    if [ -n "$time_line" ]; then
      echo "Round $i: $time_line" | tee -a "$logfile"
    fi
    echo "Full run output stored at $tmpfile" | tee -a "$logfile"
    # keep the tmpfile for later inspection and break
    break
  fi

  rm -f "$tmpfile"
done

echo "" | tee -a "$logfile"
if $pass; then
  echo "BasicSnapshot passed ${passed_count}/10" | tee -a "$logfile"
else
  echo "BasicSnapshot failed at round ${failed_round}. Passed ${passed_count}/10" | tee -a "$logfile"
fi
echo "Detailed logs are saved in $logfile"