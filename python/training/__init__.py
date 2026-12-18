"""A training run that can go back: a LoRA trained in segments from a Delta Lake table, with a checkpoint after each.

When a section of the data turns out to be bad, the run goes back to the last checkpoint that never saw it, leaves
the section out and goes forward again. The run finds a section by itself when a row and its neighbours are far off,
a person can name one at any time, and a corrected version of the table can be taken up half way. The order of the
rows is recorded once, so the adapter that comes out is the one a run on that data from the start would have made,
to the last bit.

The same workflow drives a LoRA on a language model (``gpu.py``) and a small one in plain Python (``small.py``).

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
