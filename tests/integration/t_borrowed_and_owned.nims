# SPDX-License-Identifier: Apache-2.0

# t_borrowed_and_owned.nim needs the library's poisoned build of borrowed
# rows, in which a row's bytes are overwritten when its callback returns.
switch("define", "pgPoisonBorrowed")
