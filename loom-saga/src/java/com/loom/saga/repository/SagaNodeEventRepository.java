package com.loom.saga.repository;

import com.loom.saga.model.SagaNodeEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface SagaNodeEventRepository extends JpaRepository<SagaNodeEvent, Long> {

    List<SagaNodeEvent> findByRootPathKeyOrderByIdAsc(String rootPathKey);

    List<SagaNodeEvent> findByPathKeyOrderByIdAsc(String pathKey);
}