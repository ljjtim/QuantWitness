"""窄元数据组装保持样本和窗口的完整金融事实。"""
import numpy as np
import pandas as pd
import pytest

from research_pipeline.research.modeling.walk_forward import assemble_daily_model_samples
from research_pipeline.research.modeling.sequence import build_sequence_windows



def fixture():
    dates = pd.bdate_range('2024-01-02', periods=8)
    rows = [(entity, day.date()) for day in dates for entity in ('B', 'A')]
    frame = pd.DataFrame(rows, columns=['entity_id', 'observation_session'])
    frame['observation_time'] = pd.to_datetime(frame.observation_session, utc=True)
    frame['feature_available_time'] = frame.observation_time
    frame['feature_count'] = 3
    frame['feature_lineage_hash'] = ['f' + str(i) for i in range(len(frame))]
    frame['x'] = np.arange(len(frame), dtype=np.float64)
    frame['y'] = np.arange(len(frame), dtype=np.float32)
    frame['z'] = np.arange(len(frame), dtype=np.int64)
    labels = frame[['entity_id', 'observation_session']].copy()
    labels['decision_time'] = frame.observation_time
    labels['label_start_time'] = frame.observation_time
    labels['label_end_time'] = frame.observation_time + pd.Timedelta(days=1)
    labels['available_time'] = labels.label_end_time
    labels['horizon_sessions'] = 1
    labels['forward_return'] = np.arange(len(frame), dtype=float) / 100
    labels['lineage_hash'] = 'label'
    return frame.sample(frac=1, random_state=5), labels.sample(frac=1, random_state=2), dates


@pytest.mark.parametrize('missing', [False, True])
def test_sample_values_dtypes_order_and_input_unchanged(missing):
    frame, labels, _ = fixture()
    if missing:
        labels.loc[labels.index[2], 'forward_return'] = np.nan
    before = frame.copy(deep=True)
    label_before = labels.copy(deep=True)
    kwargs = dict(horizon_sessions=1, _feature_context=(frame, ('x', 'y', 'z')), allow_missing_target=missing)
    ordered_labels = labels.sort_values(['observation_session', 'entity_id'], kind='stable')
    positions = pd.MultiIndex.from_frame(frame[['entity_id','observation_session']]).get_indexer(
        pd.MultiIndex.from_frame(ordered_labels[['entity_id','observation_session']]))
    expected = frame.iloc[positions].reset_index(drop=True)
    expected['horizon_sessions'] = 1
    expected['sample_id'] = expected.entity_id + ':' + expected.observation_session.astype(str) + ':h1'
    for target, source in [('decision_time','decision_time'),('label_start_time','label_start_time'),('label_end_time','label_end_time'),('label_available_time','available_time'),('target','forward_return'),('label_lineage_hash','lineage_hash')]:
        expected[target] = ordered_labels[source].to_numpy() if source not in ('decision_time','label_start_time','label_end_time','available_time') else ordered_labels[source].array
    expected = expected[['horizon_sessions','sample_id','entity_id','observation_session','observation_time','feature_available_time','decision_time','label_start_time','label_end_time','label_available_time','target','feature_lineage_hash','label_lineage_hash','x','y','z']]
    columns = ('x','y','z')
    actual, actual_columns = assemble_daily_model_samples(pd.DataFrame(), labels, **kwargs)
    pd.testing.assert_frame_equal(actual, expected)
    assert actual_columns == columns
    pd.testing.assert_frame_equal(frame, before)
    pd.testing.assert_frame_equal(labels, label_before)


@pytest.mark.parametrize('trim', [False, True])
def test_window_values_dtypes_members_and_exclusions_unchanged(trim):
    frame, labels, dates = fixture()
    targets = labels[['entity_id', 'observation_session', 'decision_time']].copy()
    targets['sample_id'] = targets.entity_id + ':' + targets.observation_session.astype(str)
    before = frame.copy(deep=True)
    kwargs = dict(calendar_sessions=dates.date if not trim else dates.date[1:], feature_columns=('x','y','z'), step_len=3, _feature_context=(frame, ('x','y','z')))
    if trim:
        targets = targets.loc[targets.observation_session.isin(dates.date[1:])]
    actual = build_sequence_windows(pd.DataFrame(), targets, **kwargs)
    expected_context = frame.loc[frame.observation_session.isin(kwargs['calendar_sessions'])].reset_index(drop=True)
    expected_context.insert(0, 'context_index', np.arange(len(expected_context), dtype=np.int64))
    pd.testing.assert_frame_equal(actual.context, expected_context)
    expected_excluded = targets.loc[targets.observation_session.isin(list(kwargs['calendar_sessions'])[:2]), 'sample_id']
    assert set(actual.exclusions.sample_id) == set(expected_excluded)
    assert set(actual.exclusions.reason_code) == {'insufficient_history'}
    for identifier, group in actual.members.groupby('sample_id', sort=False):
        history = actual.context.iloc[group.context_index.to_numpy()]
        endpoint = targets.loc[targets.sample_id.eq(identifier)].iloc[0]
        assert list(group.step) == [0, 1, 2]
        assert set(history.entity_id) == {endpoint.entity_id}
        assert history.observation_session.iloc[-1] == endpoint.observation_session
    pd.testing.assert_frame_equal(frame, before)
