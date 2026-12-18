"""A report on a schedule, in place of a cron job.

The schedule lives in the Temporal Service, not on a machine: it can be paused, run by hand, and asked to make up
the runs it missed, and each run is a workflow with a history, retries and an owner.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
