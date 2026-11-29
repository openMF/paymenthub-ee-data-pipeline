package org.mifos.phee.operator.entity.variable;

import org.springframework.data.repository.CrudRepository;

import java.util.List;
import java.util.Optional;

public interface VariableRepository extends CrudRepository<Variable, Long> {

    List<Variable> findByWorkflowInstanceKey(Long workflowInstanceKey);

    /**
     * The stored value of one variable of a workflow (PHEE-525): the newest, as nothing in the schema stops two
     * rows for one (instance, name), and a single-result query would then throw on every record of it.
     */
    Optional<Variable> findFirstByWorkflowInstanceKeyAndNameOrderByTimestampDesc(Long workflowInstanceKey, String name);

}
