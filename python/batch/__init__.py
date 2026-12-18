"""A large batch: one parent workflow starts a child workflow per customer statement and waits for them all.

Each child has its own history and retries. A statement that fails for good is counted in the result, and never holds
up or fails the rest; a lost worker costs a few seconds, not the batch.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
