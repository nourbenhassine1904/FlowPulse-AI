import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
import pandas as pd

COLORS = ["#0EA5E9","#6366F1","#14B8A6","#F97316","#EF4444"]
RISKS = dict(LOW="#22C55E",MODERATE="#FACC15",HIGH="#F97316",CRITICAL="#EF4444")


def plot(fig,title,unit="",height=365):
    fig.update_layout(separators=", ",title=dict(text=title,x=.04,font_size=16),
                      margin=dict(t=62,l=74,r=30,b=66),height=height,
                      paper_bgcolor="white",plot_bgcolor="white",colorway=COLORS,
                      font=dict(color="#16324F",family="Arial"),hovermode="closest",
                      legend=dict(orientation="h",y=-.23),yaxis_title=unit)
    fig.update_yaxes(automargin=True,title_standoff=10,gridcolor="#E9EFF6",zerolinecolor="#CBD5E1")
    fig.update_xaxes(showgrid=False,automargin=True,title_standoff=8)
    st.plotly_chart(fig,theme=None,width="stretch",config={"displaylogo":False,"responsive":True})


def compare(series,title):
    fig = go.Figure()
    for name,dates,values in series:
        data = pd.Series(values.to_numpy(),index=pd.to_datetime(dates)).sort_index().asfreq("h")
        fig.add_scatter(x=data.index,y=data,name=name,connectgaps=False,
                        mode="lines+markers" if len(data)<170 else "lines",
                        marker_size=4,line_width=2)
    plot(fig,title,"Véhicules / h",410)


def heat(table,title):
    fig = px.imshow(table,color_continuous_scale=["#effaff","#38bdf8","#4f46e5"],
                    aspect="auto",text_auto=".0f" if table.shape[1]<=7 else False)
    plot(fig,title)
