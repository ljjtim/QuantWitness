"""节点资源显式覆盖默认值并绑定原声明身份。"""
from dataclasses import replace
from types import SimpleNamespace
import pytest
from research_pipeline.extensions import OperatorNodeRecipe,OperatorContractError
from research_pipeline.runtime.operator_registry import effective_node_resource_profile,_node_configuration_hash

DEFAULT={'memory_bytes':1024,'cpu_slots':1,'process_slots':2,'temp_bytes':2048,'wall_seconds':60}
def node(**kwargs):return OperatorNodeRecipe('fit','research.model.fit','2.0.0',(),{},(),**kwargs)

def test_partial_profile_is_frozen_roundtripped_and_identity_bound():
    plain=node();declared={'memory_bytes':4096,'process_slots':4};changed=node(resource_profile=declared);declared['memory_bytes']=1
    assert effective_node_resource_profile(plain,SimpleNamespace(resource_profile=DEFAULT))==DEFAULT
    effective=effective_node_resource_profile(changed,SimpleNamespace(resource_profile=DEFAULT))
    assert effective=={**DEFAULT,'memory_bytes':4096,'process_slots':4}
    assert OperatorNodeRecipe.from_dict(changed.to_dict())==changed
    assert 'resource_profile' not in plain.to_dict()
    assert changed.content_hash!=plain.content_hash
    plan=SimpleNamespace(request_ids=(),queries=(),root_seed=7,fixed_clock='2020-01-01T00:00:00Z')
    assert _node_configuration_hash(plan,plain)!=_node_configuration_hash(plan,changed)
    assert replace(changed,parameters={'value':1}).resource_profile==changed.resource_profile

@pytest.mark.parametrize('profile',[{'memory_bytes':0},{'cpu_slots':True},{'wall_seconds':-1},{'temp_bytes':None},{'unknown':1},[],None])
def test_invalid_explicit_resource_profile_rejected(profile):
    payload=node().to_dict();payload['resource_profile']=profile
    with pytest.raises(OperatorContractError):OperatorNodeRecipe.from_dict(payload)

@pytest.mark.parametrize('dimension',list(DEFAULT))
def test_every_dimension_merges_without_changing_others(dimension):
    effective=effective_node_resource_profile(node(resource_profile={dimension:13}),SimpleNamespace(resource_profile=DEFAULT))
    assert effective=={**DEFAULT,dimension:13}

def test_process_slot_mapping_uses_same_effective_profile():
    from research_pipeline.runtime.operator_registry import operator_process_slots_by_node
    recipe_node=node(resource_profile={'process_slots':7})
    spec=SimpleNamespace(resource_profile=DEFAULT,operator_id=recipe_node.operator_id)
    registry=SimpleNamespace(require_operator=lambda *args:spec,
        binding=lambda *args:SimpleNamespace(implementation_token=None,implementation_id='core.fit'))
    recipe=SimpleNamespace(nodes=(recipe_node,))
    dag=SimpleNamespace(nodes=(SimpleNamespace(node_id='fit',implementation_id='core.fit'),))
    assert operator_process_slots_by_node(dag,recipe,registry)=={'fit':7}

