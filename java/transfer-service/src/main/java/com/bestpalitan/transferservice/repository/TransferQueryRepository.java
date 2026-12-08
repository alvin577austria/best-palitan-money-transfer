package com.bestpalitan.transferservice.repository;

import java.util.List;

import org.springframework.stereotype.Repository;

import com.bestpalitan.transferservice.model.Transfer;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import jakarta.persistence.TypedQuery;

/**
 * Handles the account-filtered, offset/limit-paginated listing that
 * GET /api/v1/transfers needs -- Spring Data's Pageable assumes page-aligned
 * offsets, so this uses the EntityManager directly to match the exact
 * offset/limit semantics the Python version exposes.
 *
 * EntityManager is field-injected via @PersistenceContext (Spring's
 * PersistenceAnnotationBeanPostProcessor only handles field/method
 * injection for it, not constructor parameters), so this deliberately
 * skips Lombok's @RequiredArgsConstructor here.
 */
@Repository
public class TransferQueryRepository {

    @PersistenceContext
    private EntityManager entityManager;

    public List<Transfer> search(String account, int limit, int offset) {
        String jpql = "SELECT t FROM Transfer t "
                + (account != null ? "WHERE t.senderAccount = :account OR t.receiverAccount = :account " : "")
                + "ORDER BY t.createdAt DESC";
        TypedQuery<Transfer> query = entityManager.createQuery(jpql, Transfer.class);
        if (account != null) {
            query.setParameter("account", account);
        }
        query.setFirstResult(offset);
        query.setMaxResults(limit);
        return query.getResultList();
    }

    public long count(String account) {
        String jpql = "SELECT COUNT(t) FROM Transfer t "
                + (account != null ? "WHERE t.senderAccount = :account OR t.receiverAccount = :account" : "");
        TypedQuery<Long> query = entityManager.createQuery(jpql, Long.class);
        if (account != null) {
            query.setParameter("account", account);
        }
        return query.getSingleResult();
    }
}
