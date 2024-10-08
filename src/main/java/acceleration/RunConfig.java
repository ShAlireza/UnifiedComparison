package acceleration;

import java.util.List;

public class RunConfig {
    private List<String> tables;

    public List<String> getTables() {
        return tables;
    }

    public void setTables(List<String> tables) {
        this.tables = tables;
    }

    @Override
    public String toString() {
        return "RunConfig{" +
                "tables=" + tables +
                '}';
    }
}
