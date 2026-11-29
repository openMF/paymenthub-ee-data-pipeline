package org.mifos.phee.operator.entity.variable;

import org.springframework.data.repository.CrudRepository;

import java.util.List;

public interface VariableRepository extends CrudRepository<Variable, Long> {

    List<Variable> findByWorkflowInstanceKey(Long workflowInstanceKey);

    /** The stored value of one variable of a workflow (PHEE-525). */
    java.util.Optional<Variable> findByWorkflowInstanceKeyAndName(Long workflowInstanceKey, String name);

}
