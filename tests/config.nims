# SPDX-License-Identifier: Apache-2.0

# Every test program is built with the library's test switches
# (src/faststreams_pg/private/test_switches.nim). They change nothing until a
# test sets one, which the tests do only in child processes of their own.
switch("define", "faststreamsPgTestSwitches")
