#!/bin/bash

if [[ $# -lt 1 ]]; then
    echo "Usage: $0 <program> [iterations] [timeout]"
    echo "  program:   Path to the producer-consumer executable"
    echo "  iterations: Number of tests (default: 10000)"
    echo "  timeout:    Timeout per test in seconds (default: 5)"
    exit 1
fi

PROGRAM="$1"
ITERATIONS="${2:-10000}"
TIMEOUT="${3:-5}"
DEADLOCK_COUNT=0
SUCCESS_COUNT=0

if [[ ! -x "$PROGRAM" ]]; then
    echo "Error: Program '$PROGRAM' not found or not executable"
    exit 1
fi

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo "========================================="
echo "Producer-Consumer Stress Test"
echo "========================================="
echo "Program: $PROGRAM"
echo "Iterations: $ITERATIONS"
echo "Timeout: ${TIMEOUT}s"
echo ""

for i in $(seq 1 $ITERATIONS); do
    NPRODUCERS=$((RANDOM % 62 + 2))      # 2-64
    NCONSUMERS=$((RANDOM % 62 + 2))      # 2-64
    ITEMS=$((RANDOM % 9900 + 100))        # 100-10000
    CAPACITY=$((2 ** (RANDOM % 8 + 3)))  # 8, 16, 32,..1024

    DELAY=$(awk -v seed=$RANDOM 'BEGIN{srand(seed); printf "%.3f", rand() * 0.9 + 0.1}')

    printf "[%5d/%d] P=%d C=%d I=%d Cap=%d Delay=%.2fs ... " \
        $i $ITERATIONS $NPRODUCERS $NCONSUMERS $ITEMS $CAPACITY $DELAY

    $PROGRAM $NPRODUCERS $NCONSUMERS $ITEMS $CAPACITY > /dev/null 2>&1 &
    PID=$!

    sleep $DELAY
    kill -QUIT $PID 2>/dev/null

    WAIT_TICKS=0
    while kill -0 $PID 2>/dev/null; do
        sleep 0.1
        ((WAIT_TICKS++))

        if [ $WAIT_TICKS -gt $((TIMEOUT * 10)) ]; then
            echo -e "${RED}DEADLOCK!${NC} (PID=$PID)"

            echo "  Thread info:"
            ps -Lp $PID -o pid,tid,state,wchan:20 2>/dev/null | sed 's/^/    /'

            kill -9 $PID 2>/dev/null
            wait $PID 2>/dev/null

            ((DEADLOCK_COUNT++))
            break
        fi
    done

    if kill -0 $PID 2>/dev/null; then
        :
    else
        wait $PID 2>/dev/null
        EXIT_CODE=$?
        if [ $EXIT_CODE -eq 0 ] || [ $EXIT_CODE -eq 130 ]; then
            echo -e "${GREEN}OK${NC}"
            ((SUCCESS_COUNT++))
        else
            echo -e "${YELLOW}EXIT($EXIT_CODE)${NC}"
        fi
    fi

    if [ $((i % 100)) -eq 0 ]; then
        echo ""
        echo "--- Progress: $i/$ITERATIONS ---"
        echo "  Success: $SUCCESS_COUNT"
        echo "  Deadlock: $DEADLOCK_COUNT"
        RATE=$(awk -v d=$DEADLOCK_COUNT -v t=$i 'BEGIN {printf "%.2f", (d / t) * 100}')
        echo "  Rate: ${RATE}%"
        echo ""
    fi
done

echo ""
echo "========================================="
echo "Test Complete"
echo "========================================="
echo "Total runs:   $ITERATIONS"
echo -e "Success:      ${GREEN}$SUCCESS_COUNT${NC}"
echo -e "Deadlock:     ${RED}$DEADLOCK_COUNT${NC}"
FINAL_RATE=$(awk -v d=$DEADLOCK_COUNT -v t=$ITERATIONS 'BEGIN {printf "%.2f", (d / t) * 100}')
echo -e "Deadlock rate: ${FINAL_RATE}%""

if [ $DEADLOCK_COUNT -eq 0 ]; then
    echo -e "\n${GREEN}✓ No deadlocks detected!${NC}"
    exit 0
else
    echo -e "\n${RED}✗ Deadlocks detected!${NC}"
    exit 1
fi
