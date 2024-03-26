For groupby we first run a reduction on table to group by lineitem rows by the supplierkey.
The output of this reduction is total number of rows per supplierkey in lineitem table.

Then we run a map and extract only the desired supplierkey values we want (only the first 10 keys: 1..10).
Finally, we run another reduce to compute the total count of supplierkey values of previous map stage.
