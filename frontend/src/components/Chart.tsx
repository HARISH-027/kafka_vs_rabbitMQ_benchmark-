import { BarChart, HeatmapChart, LineChart, ScatterChart } from "echarts/charts";
import {
  GridComponent, MarkAreaComponent, MarkLineComponent, TooltipComponent, VisualMapComponent,
} from "echarts/components";
import * as echarts from "echarts/core";
import { CanvasRenderer } from "echarts/renderers";
import { useEffect, useRef } from "react";

echarts.use([
  BarChart, HeatmapChart, LineChart, ScatterChart, GridComponent, MarkAreaComponent,
  MarkLineComponent, TooltipComponent, VisualMapComponent, CanvasRenderer,
]);

export type ChartOption = echarts.EChartsCoreOption;

export const INK = "#14181f";
export const MUTED = "#5b6472";
export const LINE = "#e3e6ea";

/** Shared axis look: hairline grid, quiet labels. */
export const axis = {
  axisLine: { lineStyle: { color: "#c9ced6" } },
  axisTick: { show: false },
  axisLabel: { color: MUTED, fontSize: 11.5, fontFamily: "IBM Plex Sans Variable" },
  splitLine: { lineStyle: { color: LINE } },
};

export const tooltip = {
  backgroundColor: "#fff",
  borderColor: "#c9ced6",
  textStyle: { color: INK, fontSize: 12.5, fontFamily: "IBM Plex Sans Variable" },
  extraCssText: "box-shadow:0 4px 14px rgb(20 24 31 / .10);border-radius:6px",
};

interface Props {
  option: ChartOption;
  height: number;
  label: string;
  /** Charts in one group share their crosshair. */
  group?: string;
  onReady?: (chart: echarts.ECharts) => void;
}

/** The only place that touches the ECharts lifecycle. */
export function Chart({ option, height, label, group, onReady }: Props) {
  const box = useRef<HTMLDivElement>(null);
  const chart = useRef<echarts.ECharts | null>(null);

  useEffect(() => {
    if (!box.current) return;
    const instance = echarts.init(box.current);
    chart.current = instance;
    if (group) {
      instance.group = group;
      echarts.connect(group);
    }
    onReady?.(instance);
    const observer = new ResizeObserver(() => instance.resize());
    observer.observe(box.current);
    return () => {
      observer.disconnect();
      instance.dispose();
      chart.current = null;
    };
  }, [group, onReady]);

  useEffect(() => {
    chart.current?.setOption({ animation: false, ...option }, { notMerge: true });
  }, [option]);

  return <div ref={box} role="img" aria-label={label} style={{ height }} className="w-full" />;
}
