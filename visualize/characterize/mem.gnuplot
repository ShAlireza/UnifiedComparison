set notitle
unset key 
set auto x
# set yrange [0:40]
set ylabel "Memory Consumption (MB)" font ",25"
## controlling y-axis and its label
set ylabel offset -2
set lmargin 10
set xtics font ",20"
set ytics font ",20"
set style data histogram
set style histogram cluster gap 1
set style fill pattern 1 border -1
set grid ytics
set boxwidth 1
set xtic scale 0
set bmargin 3
set terminal pdf size 8,4
set output 'mem.pdf'
plot 	'mem.data' using 2:xtic(1) ti col lc rgb "#FFFFBF" lw 3 fill pattern 3