set notitle
unset key 
set auto x
# set yrange [0:10000]
set ylabel "Total Instructions (million)" font ",25"
## controlling y-axis and its label
set ylabel offset -4
set logscale y
set format y "%4.0e"
set lmargin 10
set xtics font ",20"
set ytics font ",20"
set style data histogram
set style histogram cluster gap 1
set style fill pattern 1 border -1
set grid ytics
set boxwidth 1
set bmargin 3
set lmargin 13
set xtic scale 0
set terminal pdf size 8,4
set output 'comp.pdf'
plot 	'comp.data' using 2:xtic(1) ti col lc rgb "#CED5DF" lw 3 fill pattern 3