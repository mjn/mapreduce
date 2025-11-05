#!/bin/sh

#
# basic map-reduce test
#
# Usage: test-mr.sh [test_name]
#   test_name: wc, indexer, map-parallel, reduce-parallel, crash, all (default)
#

RACE=

# uncomment this to run the tests with the Go race detector.
#RACE=-race

# Set default log level to info (can be overridden by setting LOG_LEVEL env var)
# Valid values: debug, info, warn, error
if [ -z "$LOG_LEVEL" ]; then
    export LOG_LEVEL="info"
fi

# Detect timeout command (Linux uses 'timeout', macOS with coreutils uses 'gtimeout')
if command -v timeout > /dev/null 2>&1; then
    TIMEOUT="timeout"
elif command -v gtimeout > /dev/null 2>&1; then
    TIMEOUT="gtimeout"
else
    echo "Warning: Neither 'timeout' nor 'gtimeout' found. Tests may hang if processes don't exit."
    echo "Install coreutils via: brew install coreutils"
    TIMEOUT=""
fi

# Change to project root directory
cd "$(dirname "$0")/.." || exit 1

# Parse command line arguments
TEST_NAME="${1:-all}"

# Clean up previous test outputs and intermediate files
rm -f output/mr-out-* output/mr-[0-9]*-[0-9]* output/mr-*-all output/mr-correct-*.txt mr-done

# make sure software is freshly built.
make clean
make all || exit 1

failed_any=0

#
# Test Functions
#

test_wc() {
    echo '***' Starting wc test.

    # Clean up any previous outputs and intermediate files
    rm -f output/mr-out-* output/mr-[0-9]*-[0-9]*

    # generate the correct output
    ./build/sequential ./build/wc.so input/pg*.txt || exit 1
    sort output/mr-out-0 > output/mr-correct-wc.txt
    rm -f output/mr-out-* output/mr-[0-9]*-[0-9]*

    $TIMEOUT -k 2s 180s ./build/master input/pg*.txt &

    # give the master time to create the sockets.
    sleep 1

    # start multiple workers.
    $TIMEOUT -k 2s 180s ./build/worker ./build/wc.so &
    $TIMEOUT -k 2s 180s ./build/worker ./build/wc.so &
    $TIMEOUT -k 2s 180s ./build/worker ./build/wc.so &

    # wait for one of the processes to exit.
    # under bash, this waits for all processes,
    # including the master.
    wait

    # the master or a worker has exited. since workers are required
    # to exit when a job is completely finished, and not before,
    # that means the job has finished.

    sort output/mr-out-* | grep . > output/mr-wc-all
    if cmp output/mr-wc-all output/mr-correct-wc.txt
    then
        echo '---' wc test: PASS
    else
        echo '---' wc output is not the same as mr-correct-wc.txt
        echo '---' wc test: FAIL
        failed_any=1
    fi

    # wait for remaining workers and master to exit.
    wait ; wait ; wait
}

test_indexer() {
    echo '***' Starting indexer test.

    # Clean up any previous outputs and intermediate files
    rm -f output/mr-out-* output/mr-[0-9]*-[0-9]*

    # generate the correct output
    ./build/sequential ./build/indexer.so input/pg*.txt || exit 1
    sort output/mr-out-0 > output/mr-correct-indexer.txt
    rm -f output/mr-out-* output/mr-[0-9]*-[0-9]*

    $TIMEOUT -k 2s 180s ./build/master input/pg*.txt &
    sleep 1

    # start multiple workers
    $TIMEOUT -k 2s 180s ./build/worker ./build/indexer.so &
    $TIMEOUT -k 2s 180s ./build/worker ./build/indexer.so

    sort output/mr-out-* | grep . > output/mr-indexer-all
    if cmp output/mr-indexer-all output/mr-correct-indexer.txt
    then
        echo '---' indexer test: PASS
    else
        echo '---' indexer output is not the same as mr-correct-indexer.txt
        echo '---' indexer test: FAIL
        failed_any=1
    fi

    wait ; wait
}


test_map_parallel() {
    echo '***' Starting map parallelism test.

    # Clean up any previous outputs and intermediate files
    rm -f output/mr-out-* output/mr-[0-9]*-[0-9]*

    $TIMEOUT -k 2s 180s ./build/master input/pg*.txt &
    sleep 1

    $TIMEOUT -k 2s 180s ./build/worker ./build/mtiming.so &
    $TIMEOUT -k 2s 180s ./build/worker ./build/mtiming.so

    NT=`cat output/mr-out-* | grep '^times-' | wc -l | sed 's/ //g'`
    if [ "$NT" != "2" ]
    then
        echo '---' saw "$NT" workers rather than 2
        echo '---' map parallelism test: FAIL
        failed_any=1
    fi

    if cat output/mr-out-* | grep '^parallel.* 2' > /dev/null
    then
        echo '---' map parallelism test: PASS
    else
        echo '---' map workers did not run in parallel
        echo '---' map parallelism test: FAIL
        failed_any=1
    fi

    wait ; wait
}


test_reduce_parallel() {
    echo '***' Starting reduce parallelism test.

    # Clean up any previous outputs and intermediate files
    rm -f output/mr-out-* output/mr-[0-9]*-[0-9]*

    $TIMEOUT -k 2s 180s ./build/master input/pg*.txt &
    sleep 1

    $TIMEOUT -k 2s 180s ./build/worker ./build/rtiming.so &
    $TIMEOUT -k 2s 180s ./build/worker ./build/rtiming.so

    NT=`cat output/mr-out-* | grep '^[a-z] 2' | wc -l | sed 's/ //g'`
    if [ "$NT" -lt "2" ]
    then
        echo '---' too few parallel reduces.
        echo '---' reduce parallelism test: FAIL
        failed_any=1
    else
        echo '---' reduce parallelism test: PASS
    fi

    wait ; wait
}


test_crash() {
    echo '***' Starting crash test.

    # Clean up any previous outputs and intermediate files
    rm -f output/mr-out-* output/mr-[0-9]*-[0-9]*

    # generate the correct output
    ./build/sequential ./build/nocrash.so input/pg*.txt || exit 1
    sort output/mr-out-0 > output/mr-correct-crash.txt
    rm -f output/mr-out-* output/mr-[0-9]*-[0-9]*

    rm -f mr-done
    ($TIMEOUT -k 2s 180s ./build/master input/pg*.txt ; touch mr-done ) &
    sleep 1

    # start multiple workers
    $TIMEOUT -k 2s 180s ./build/worker ./build/crash.so &

    # mimic rpc.go's masterSock()
    SOCKNAME=/var/tmp/sock-mr-`id -u`

    ( while [ -e $SOCKNAME -a ! -f mr-done ]
      do
        $TIMEOUT -k 2s 180s ./build/worker ./build/crash.so
        sleep 1
      done ) &

    ( while [ -e $SOCKNAME -a ! -f mr-done ]
      do
        $TIMEOUT -k 2s 180s ./build/worker ./build/crash.so
        sleep 1
      done ) &

    while [ -e $SOCKNAME -a ! -f mr-done ]
    do
      $TIMEOUT -k 2s 180s ./build/worker ./build/crash.so
      sleep 1
    done

    wait
    wait
    wait

    rm $SOCKNAME
    sort output/mr-out-* | grep . > output/mr-crash-all
    if cmp output/mr-crash-all output/mr-correct-crash.txt
    then
        echo '---' crash test: PASS
    else
        echo '---' crash output is not the same as mr-correct-crash.txt
        echo '---' crash test: FAIL
        failed_any=1
    fi
}

#
# Run tests based on command line argument
#

case "$TEST_NAME" in
    wc)
        test_wc
        ;;
    indexer)
        test_indexer
        ;;
    map-parallel)
        test_map_parallel
        ;;
    reduce-parallel)
        test_reduce_parallel
        ;;
    crash)
        test_crash
        ;;
    all)
        test_wc
        test_indexer
        test_map_parallel
        test_reduce_parallel
        test_crash
        ;;
    *)
        echo "Unknown test: $TEST_NAME"
        echo "Usage: $0 [test_name]"
        echo "  Available tests: wc, indexer, map-parallel, reduce-parallel, crash, all"
        exit 1
        ;;
esac

if [ $failed_any -eq 0 ]; then
    echo '***' PASSED ALL TESTS
else
    echo '***' FAILED SOME TESTS
    exit 1
fi
