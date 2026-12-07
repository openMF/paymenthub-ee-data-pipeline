package org.mifos.phee.operator.entity.variable;


import org.mifos.phee.operator.entity.parent.AbstractPersistableCustom;
import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.With;
import org.eclipse.persistence.annotations.Index;

@Entity
@IdClass(VariableId.class)
@Table(name = "variables")
@Cacheable(false)
@Data
@With
@NoArgsConstructor
@AllArgsConstructor
public class Variable {

    @Id
    @Column(name = "WORKFLOW_INSTANCE_KEY")
    private Long workflowInstanceKey;

    @Id
    @Column(name = "NAME")
    private String name;

    @Column(name = "WORKFLOW_KEY")
    private Long workflowKey;

    @Column(name = "TIMESTAMP")
    private Long timestamp;

    /** The Zeebe record's position: the order of a workflow's records (PHEE-528; bff migration V47). */
    @Column(name = "POSITION")
    private Long position;

    @Lob
    @Column(name = "VALUE")
    private String value;

}
