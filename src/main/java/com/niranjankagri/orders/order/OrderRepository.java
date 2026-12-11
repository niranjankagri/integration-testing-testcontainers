package com.niranjankagri.orders.order;

import java.util.List;
import java.util.Optional;
import org.springframework.data.relational.core.sql.LockMode;
import org.springframework.data.relational.repository.Lock;
import org.springframework.data.repository.ListCrudRepository;

/** Spring Data JDBC repository for the orders table; Spring writes the query from the method name. */
public interface OrderRepository extends ListCrudRepository<Order, Long> {

    List<Order> findByCustomerOrderByCreatedAtDescIdDesc(String customer);

    /** Reads the order and locks its row until the transaction ends, so a decision is never based on an old status. */
    @Lock(LockMode.PESSIMISTIC_WRITE)
    Optional<Order> findWithLockById(Long id);
}
