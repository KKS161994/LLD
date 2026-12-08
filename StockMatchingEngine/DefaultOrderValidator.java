package StockMatchingEngine;

public final class DefaultOrderValidator implements OrderValidator {
    public void validate(long customer, Side side, long price, long qty) {
        if (customer < 0 || side == null || price <= 0 || qty <= 0)
            throw new IllegalArgumentException("invalid order");
    }
}
