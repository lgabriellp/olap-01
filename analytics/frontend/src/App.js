import React, { useState, useEffect, useRef, useCallback } from 'react';
import { ResponsiveBar } from '@nivo/bar';
import './App.css';

const API_URL = 'http://localhost:8080/api/query';
const PAGE_SIZE = 50;

const fields = [
  { name: 'event_time', type: 'datetime' },
  { name: 'event_type', type: 'string', lowCardinality: true },
  { name: 'product_id', type: 'number' },
  { name: 'category_id', type: 'number' },
  { name: 'category_code', type: 'string', lowCardinality: true },
  { name: 'brand', type: 'string' },
  { name: 'price', type: 'number' },
  { name: 'user_id', type: 'number' },
  { name: 'user_session', type: 'string' }, // UUID is a string here
];

const operators = {
  string: ['eq', 'like', 'in'],
  number: ['eq', 'gt', 'gte', 'lt', 'lte', 'in'],
  datetime: ['eq', 'gt', 'gte', 'lt', 'lte'],
};

const transformDataForNivo = (rawData, groupBy) => {
  if (!rawData || rawData.length === 0) return { data: [], keys: [] };

  if (!groupBy) {
      const data = rawData.map(d => ({ day: d.day, count: d.count }));
      return { data, keys: ['count'] };
  }

  const groupTotals = {};
  rawData.forEach(d => {
      if (d.group !== null) {
          groupTotals[d.group] = (groupTotals[d.group] || 0) + d.count;
      }
  });

  const TOP_N_GROUPS = 19; // Keep top 19 + "Other"
  const sortedGroups = Object.keys(groupTotals).sort((a, b) => groupTotals[b] - groupTotals[a]);
  
  const topGroups = new Set(sortedGroups.slice(0, TOP_N_GROUPS));
  const finalKeys = sortedGroups.slice(0, TOP_N_GROUPS);
  if (sortedGroups.length > TOP_N_GROUPS) {
    finalKeys.push('Other');
  }

  const dataMap = new Map();

  rawData.forEach(d => {
      const day = d.day;
      if (!dataMap.has(day)) {
          const newDayData = { day };
          finalKeys.forEach(k => newDayData[k] = 0);
          dataMap.set(day, newDayData);
      }

      if (d.group !== null) {
          if (topGroups.has(d.group)) {
              dataMap.get(day)[d.group] = d.count;
          } else {
              dataMap.get(day)['Other'] = (dataMap.get(day)['Other'] || 0) + d.count;
          }
      }
  });

  const data = Array.from(dataMap.values()).sort((a, b) => new Date(a.day) - new Date(b.day));
  return { data, keys: finalKeys };
};

const getXTickValues = (data, maxTicks = 10) => {
  if (!data || data.length <= maxTicks) {
      return undefined; // Let nivo decide
  }
  const step = Math.ceil(data.length / maxTicks);
  return data.map(d => d.day).filter((_, i) => (i % step === 0));
};

const humanize = value => {
  if (value >= 1e9) return `${Number((value / 1e9).toFixed(1))}G`;
  if (value >= 1e6) return `${Number((value / 1e6).toFixed(1))}M`;
  if (value >= 1e3) return `${Number((value / 1e3).toFixed(1))}K`;
  return value;
};

function App() {
  const [events, setEvents] = useState([]);
  const [offset, setOffset] = useState(0);
  const [hasMore, setHasMore] = useState(true);
  const [isLoading, setIsLoading] = useState(false);
  const [filters, setFilters] = useState([]);
  const [activeFilters, setActiveFilters] = useState([]);
  const [groupBy, setGroupBy] = useState('');
  const [chartData, setChartData] = useState({ data: [], keys: [] });
  const [distinctValues, setDistinctValues] = useState({});
  const observer = useRef();
  const isLoadingRef = useRef(isLoading);
  isLoadingRef.current = isLoading;

  const formatFiltersForAPI = useCallback((filtersToFormat) => {
    if (filtersToFormat.length === 0) {
      return [];
    }
  
    const conjunction = {};
    filtersToFormat.forEach(filter => {
      if (filter.field && filter.op && filter.value) {
        const key = `${filter.field}__${filter.op}`;
        let value = filter.value;
        const fieldType = fields.find(f => f.name === filter.field)?.type;

        if (fieldType === 'datetime' && typeof value === 'string' && value) {
          value = new Date(value).toISOString().slice(0, 19).replace('T', ' ');
        }
        
        if (fieldType === 'number') {
          value = parseFloat(value);
          if (isNaN(value)) {
            // handle invalid number input gracefully
            return;
          }
        }
        
        if (filter.op === 'in') {
          value = value.split(',').map(s => s.trim());
          if (fieldType === 'number') {
            value = value.map(v => parseFloat(v)).filter(v => !isNaN(v));
          }
        }
        conjunction[key] = value;
      }
    });
    return Object.keys(conjunction).length > 0 ? [conjunction] : [];
  }, []);

  const fetchChartData = useCallback(async () => {
    try {
      const response = await fetch(`${API_URL.replace('/query', '/timeseries')}?groupBy=${groupBy}`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({
          filters: formatFiltersForAPI(activeFilters),
        }),
      });
      if (!response.ok) {
        throw new Error('Network response was not ok for chart data');
      }
      const rawData = await response.json();
      const { data, keys } = transformDataForNivo(rawData, groupBy);
      setChartData({ data, keys });
    } catch (error) {
      console.error('Failed to fetch chart data:', error);
    }
  }, [activeFilters, groupBy, formatFiltersForAPI]);

  const fetchEvents = useCallback(async (currentOffset) => {
    if (isLoadingRef.current) return;
    setIsLoading(true);

    try {
      const response = await fetch(API_URL, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({
          filters: formatFiltersForAPI(activeFilters),
          limit: PAGE_SIZE,
          offset: currentOffset,
        }),
      });
      if (!response.ok) {
        throw new Error('Network response was not ok');
      }
      const newEvents = await response.json();
      
      if (currentOffset === 0) {
        setEvents(newEvents);
      } else {
        setEvents(prevEvents => [...prevEvents, ...newEvents]);
      }
      setHasMore(newEvents.length === PAGE_SIZE);
      if (newEvents.length > 0) {
        setOffset(currentOffset + PAGE_SIZE);
      }
    } catch (error) {
      console.error('Failed to fetch events:', error);
    } finally {
      setIsLoading(false);
    }
  }, [activeFilters, formatFiltersForAPI]);

  useEffect(() => {
    fetchEvents(0);
  }, [fetchEvents]);

  useEffect(() => {
    fetchChartData();
  }, [fetchChartData]);

  useEffect(() => {
    const fetchDistinctValues = async () => {
      const newDistinctValues = {};
      const lowCardinalityFields = fields.filter(f => f.lowCardinality);

      for (const field of lowCardinalityFields) {
        try {
          const response = await fetch(API_URL.replace('/query', `/distinct_values?field=${field.name}`), {
            method: 'GET',
          });
          if (response.ok) {
            const values = await response.json();
            newDistinctValues[field.name] = values.sort();
          }
        } catch (error) {
          console.error(`Failed to fetch distinct values for ${field.name}:`, error);
        }
      }
      setDistinctValues(newDistinctValues);
    };

    fetchDistinctValues();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const lastEventElementRef = useCallback(node => {
    if (isLoading) return;
    if (observer.current) observer.current.disconnect();
    observer.current = new IntersectionObserver(entries => {
      if (entries[0].isIntersecting && hasMore) {
        fetchEvents(offset);
      }
    });
    if (node) observer.current.observe(node);
  }, [isLoading, hasMore, fetchEvents, offset]);

  const handleBarClick = (bar) => {
    if (!groupBy || bar.id === 'count' || bar.id === 'Other') return;

    const newFilter = {
      field: groupBy,
      op: 'eq',
      value: bar.id.toString(),
    };

    const filterExists = filters.some(
      f => f.field === newFilter.field && f.op === newFilter.op && f.value === newFilter.value
    );

    if (!filterExists) {
      setFilters(prevFilters => [...prevFilters, newFilter]);
    }
  };

  const handleCellClick = (field, value) => {
    if (value === null || value === undefined) return;

    const fieldDef = fields.find(f => f.name === field);
    if (!fieldDef) return;

    let filterValue = value;

    if (fieldDef.type === 'datetime') {
      const d = new Date(value);
      const pad = (num) => num.toString().padStart(2, '0');
      filterValue = `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}`;
    }

    const newFilter = {
      field: field,
      op: 'eq',
      value: filterValue.toString(),
    };

    const filterExists = filters.some(
      f => f.field === newFilter.field && f.op === newFilter.op && f.value === newFilter.value
    );

    if (!filterExists) {
      setFilters(prevFilters => [...prevFilters, newFilter]);
    }
  };

  const addFilter = () => {
    setFilters([...filters, { field: fields[0].name, op: operators[fields[0].type][0], value: '' }]);
  };

  const removeFilter = (index) => {
    setFilters(filters.filter((_, i) => i !== index));
  };

  const updateFilter = (index, key, value) => {
    const newFilters = [...filters];
    const oldFilter = newFilters[index];
    newFilters[index] = { ...oldFilter, [key]: value };
    
    if (key === 'field') {
      const newField = fields.find(f => f.name === value);
      newFilters[index].op = operators[newField.type][0];
      newFilters[index].value = '';
    }
  
    setFilters(newFilters);
  };
  
  const getInputType = (fieldName) => {
    const field = fields.find(f => f.name === fieldName);
    if (!field) return 'text';
    switch (field.type) {
        case 'number': return 'number';
        case 'datetime': return 'datetime-local';
        default: return 'text';
    }
  }

  const handleApplyFilters = () => {
    setOffset(0);
    setHasMore(true);
    setActiveFilters([...filters]);
  };

  return (
    <main>
      <section className="chart-pane">
        <div className="chart-controls">
          <select value={groupBy} onChange={e => setGroupBy(e.target.value)}>
            <option value="">-- Group By --</option>
            {fields.filter(f => f.lowCardinality).map(f => (
              <option key={f.name} value={f.name}>{f.name}</option>
            ))}
          </select>
        </div>
        <div className="chart-container">
          <ResponsiveBar
            data={chartData.data}
            keys={chartData.keys}
            indexBy="day"
            margin={{ top: 50, right: 20, bottom: 50, left: 80 }}
            padding={0.3}
            valueScale={{ type: 'linear' }}
            valueFormat={v => humanize(v)}
            indexScale={{ type: 'band', round: true }}
            colors={{ scheme: 'set3' }}
            theme={{ background: '#ffffff' }}
            borderColor={{
                from: 'color',
                modifiers: [ [ 'darker', 1.6 ] ]
            }}
            axisTop={null}
            axisRight={null}
            axisBottom={{
                tickSize: 5,
                tickPadding: 5,
                tickRotation: 0,
                legend: 'day',
                legendPosition: 'middle',
                legendOffset: 32,
                tickValues: getXTickValues(chartData.data),
            }}
            axisLeft={{
                tickSize: 5,
                tickPadding: 5,
                tickRotation: 0,
                legend: 'count',
                legendPosition: 'middle',
                legendOffset: -40,
                format: v => humanize(v),
                tickValues: 10,
            }}
            enableLabel={false}
            onClick={handleBarClick}
            role="application"
          />
        </div>
      </section>
      <div className="grid">
        <article className="main-content">
          <h1>Events</h1>
        <table>
          <thead>
            <tr>
              <th>Event Time</th>
              <th>Event Type</th>
              <th>Product ID</th>
              <th>Category ID</th>
              <th>Category Code</th>
              <th>Brand</th>
              <th>Price</th>
              <th>User ID</th>
              <th>User Session</th>
            </tr>
          </thead>
          <tbody>
            {events.map((event, index) => {
              const isLastElement = events.length === index + 1;
              return (
                <tr ref={isLastElement ? lastEventElementRef : null} key={`${event.user_session}-${event.event_time}-${index}`}>
                  <td onClick={() => handleCellClick('event_time', event.event_time)}>{new Date(event.event_time).toLocaleString()}</td>
                  <td onClick={() => handleCellClick('event_type', event.event_type)}>{event.event_type}</td>
                  <td onClick={() => handleCellClick('product_id', event.product_id)}>{event.product_id}</td>
                  <td onClick={() => handleCellClick('category_id', event.category_id)}>{event.category_id}</td>
                  <td onClick={() => handleCellClick('category_code', event.category_code)}>{event.category_code}</td>
                  <td onClick={() => handleCellClick('brand', event.brand)}>{event.brand}</td>
                  <td onClick={() => handleCellClick('price', event.price)}>{event.price.toFixed(2)}</td>
                  <td onClick={() => handleCellClick('user_id', event.user_id)}>{event.user_id}</td>
                  <td onClick={() => handleCellClick('user_session', event.user_session)}>{event.user_session}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
        {isLoading && <progress />}
        {!isLoading && events.length === 0 && <p>No events found.</p>}
        </article>
        <aside className="filter-pane">
          <article>
            <h2>Filters</h2>
            <div className="filter-list">
          {filters.map((filter, index) => {
            const field = fields.find(f => f.name === filter.field);
            const fieldType = field ? field.type : 'string';

            return (
              <div className="filter-row" key={index}>
                <select value={filter.field} onChange={e => updateFilter(index, 'field', e.target.value)}>
                  {fields.map(f => (
                    <option key={f.name} value={f.name}>{f.name}</option>
                  ))}
                </select>
                <select value={filter.op} onChange={e => updateFilter(index, 'op', e.target.value)}>
                  {operators[fieldType].map(o => (
                    <option key={o} value={o}>{o}</option>
                  ))}
                </select>
                { field?.lowCardinality && distinctValues[field.name] ? (
                  <select value={filter.value} onChange={e => updateFilter(index, 'value', e.target.value)}>
                    <option value="">-- select a value --</option>
                    {distinctValues[field.name].map(v => (
                      <option key={v} value={v}>{v}</option>
                    ))}
                  </select>
                ) : (
                  <input 
                    type={getInputType(filter.field)}
                    value={filter.value} 
                    onChange={e => updateFilter(index, 'value', e.target.value)}
                    placeholder="value"
                  />
                )}
                <button className="secondary outline" onClick={() => removeFilter(index)}>✕</button>
              </div>
            )
          })}
        </div>
        <div className="filter-controls">
          <button className="secondary outline" onClick={addFilter}>Add Filter</button>
          <button onClick={handleApplyFilters}>Apply Filters</button>
        </div>
          </article>
        </aside>
      </div>
    </main>
  );
}

export default App;
