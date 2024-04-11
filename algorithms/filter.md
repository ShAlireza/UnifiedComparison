There is a for loop with an if condition in it that checks for the filtering condition and filter out rows.
Then it populates a bitmap with 1s and 0s. We have a 1 if the row satisfies the filter condition and a 0 otherwise.

```
for (int i = 0; i < rowsCount; i++) {
    if (filterExpression) {
        bitmap[i] = 1;
    } else {
        bitmap[i] = 0;
    }
}
```
