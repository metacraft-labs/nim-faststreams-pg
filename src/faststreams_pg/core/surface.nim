# SPDX-License-Identifier: Apache-2.0

## The part of the public interface that every adapter shares: the core's
## types and the procedures on them that need no event loop. An adapter
## module (asyncdispatch.nim) re-exports this module beside its own
## procedures, the ones that wait: they return the adapter's futures.
##
## The core's interface to adapters (the state machines, the procedures and
## their steps, the bindings) is not part of it: an application never calls
## it. Nor are the constructors of the library's errors: the errors are
## public (core/types.nim, ERRORS), and only the library builds them.

import ./[types, connection, cancel, rotating_target, pool, verified_tls,
          prepare_script]

export types except borrowedRow, connectionError, serverError,
  pipelineAborted, poolRefused, deadlineExceeded, usageError, cancelledError,
  readServerFields, catalogKey, isTransactionControl
export prepare_script
export connection.PgConnection, connection.close, connection.isOpen,
  connection.backendPid, connection.transactionStatus,
  connection.preparedNames, connection.channels, connection.openedOffLoop,
  connection.withConnectTimeout, connection.DefaultCancelGraceMs,
  connection.onNotice, connection.`onNotice=`, connection.noticesDropped
export rotating_target.Reresolver, rotating_target.RotatingTarget,
  rotating_target.newRotatingTarget, rotating_target.isAuthFailure
export pool.PgPool, pool.Jitter, pool.RefillFirstDelayMs,
  pool.RefillMaxDelayMs, pool.refillDelayMs, pool.jitteredMs,
  pool.refillWaitMs, pool.rotation, pool.idleCount, pool.withhold, pool.close,
  pool.PoolStats, pool.stats
export verified_tls except RefusedBeforeConnecting
export cancel.Canceller, cancel.newCanceller, cancel.cancel
